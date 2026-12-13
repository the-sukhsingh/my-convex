//! Database-instance budgets, shared by every cloned native connection.
use std::path::PathBuf;

use crate::AnalyticsError;

/// These constrain DuckDB-managed buffers and spill files, not process RSS,
/// database/WAL size, or individual tenants. Changes require reopening the DB.
#[derive(Clone, Debug)]
pub struct NativeLimits {
    pub memory_bytes: u64,
    pub max_temp_bytes: u64,
    pub threads: u16,
    /// None uses DuckDB's database-specific default spill directory.
    pub temp_directory: Option<PathBuf>,
}

impl Default for NativeLimits {
    fn default() -> Self {
        Self {
            memory_bytes: 512 * 1024 * 1024,
            max_temp_bytes: 1024 * 1024 * 1024,
            threads: 2,
            temp_directory: None,
        }
    }
}

impl NativeLimits {
    pub(crate) fn config(&self) -> Result<duckdb::Config, AnalyticsError> {
        if !(16 * 1024 * 1024..=i64::MAX as u64).contains(&self.memory_bytes) {
            return Err(AnalyticsError::InvalidInput(
                "native memory budget must be 16777216–9223372036854775807 bytes".into(),
            ));
        }
        if self.max_temp_bytes > i64::MAX as u64 {
            return Err(AnalyticsError::InvalidInput(
                "native temporary storage budget must be 0–9223372036854775807 bytes".into(),
            ));
        }
        if !(1..=256).contains(&self.threads) {
            return Err(AnalyticsError::InvalidInput(
                "native thread budget must be 1–256".into(),
            ));
        }
        let directory = self
            .temp_directory
            .as_ref()
            .map(|path| {
                let value = path.to_str().filter(|s| !s.is_empty() && !s.contains('\0'));
                value.ok_or_else(|| {
                    AnalyticsError::InvalidInput(
                        "native temporary directory must be a nonempty UTF-8 path without NUL"
                            .into(),
                    )
                })
            })
            .transpose()?;
        let mut config = duckdb::Config::default()
            .max_memory(&format!("{}B", self.memory_bytes))?
            .with(
                "max_temp_directory_size",
                format!("{}B", self.max_temp_bytes),
            )?
            .threads(i64::from(self.threads))?;
        if let Some(directory) = directory {
            // Config values go through the native config API, never SQL text.
            config = config.with("temp_directory", directory)?;
        }
        Ok(config)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn invalid_budgets_and_paths_reject_before_native_open() {
        for limits in [
            NativeLimits {
                memory_bytes: 0,
                ..Default::default()
            },
            NativeLimits {
                memory_bytes: 16 * 1024 * 1024 - 1,
                ..Default::default()
            },
            NativeLimits {
                memory_bytes: u64::MAX,
                ..Default::default()
            },
            NativeLimits {
                max_temp_bytes: u64::MAX,
                ..Default::default()
            },
            NativeLimits {
                threads: 0,
                ..Default::default()
            },
            NativeLimits {
                threads: 257,
                ..Default::default()
            },
            NativeLimits {
                temp_directory: Some(PathBuf::new()),
                ..Default::default()
            },
            NativeLimits {
                temp_directory: Some(PathBuf::from("invalid\0path")),
                ..Default::default()
            },
        ] {
            assert!(matches!(
                limits.config(),
                Err(AnalyticsError::InvalidInput(_))
            ));
        }
        #[cfg(unix)]
        {
            use std::os::unix::ffi::OsStringExt;
            let limits = NativeLimits {
                temp_directory: Some(std::ffi::OsString::from_vec(vec![0xff]).into()),
                ..Default::default()
            };
            assert!(matches!(
                limits.config(),
                Err(AnalyticsError::InvalidInput(_))
            ));
        }
    }
}
