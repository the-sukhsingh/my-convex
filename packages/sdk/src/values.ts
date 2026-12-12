/** Strict, immutable validators shared by event schemas and function arguments. */
export class ValidationError extends Error {
  constructor(public readonly path: string, detail: string) {
    super(`${path}: ${detail}`);
    this.name = "ValidationError";
  }
}

export interface Validator<T> {
  readonly description: Readonly<Record<string, unknown>>;
  parse(value: unknown): T;
  readonly _parse: (value: unknown, path: string, depth: number) => T;
}
export type Infer<V extends Validator<unknown>> = V extends Validator<infer T> ? T : never;
export type Shape = Readonly<Record<string, Validator<unknown>>>;
export type ObjectValue<S extends Shape> = {
  readonly [K in keyof S as undefined extends Infer<S[K]> ? never : K]: Infer<S[K]>;
} & {
  readonly [K in keyof S as undefined extends Infer<S[K]> ? K : never]?: Exclude<Infer<S[K]>, undefined>;
};

function validator<T>(
  description: Record<string, unknown>,
  parse: (value: unknown, path: string, depth: number) => T,
): Validator<T> {
  const checked = (value: unknown, path: string, depth: number): T => {
    if (depth > 32) throw new ValidationError(path, "maximum nesting depth is 32");
    return parse(value, path, depth);
  };
  return Object.freeze({ description: Object.freeze(description), _parse: checked,
    parse: (value: unknown) => checked(value, "$", 0) });
}

export function plainObject(value: unknown, path = "$"): Record<string, unknown> {
  if (value === null || typeof value !== "object" || Array.isArray(value)
    || ![Object.prototype, null].includes(Object.getPrototypeOf(value))) {
    throw new ValidationError(path, "expected a plain object");
  }
  for (const key of Reflect.ownKeys(value)) {
    if (typeof key !== "string" || !Object.getOwnPropertyDescriptor(value, key)?.enumerable
      || !Object.hasOwn(Object.getOwnPropertyDescriptor(value, key)!, "value")) {
      throw new ValidationError(path, "expected enumerable string data fields");
    }
  }
  return value as Record<string, unknown>;
}

function isUnicode(value: string): boolean {
  return !/[\uD800-\uDBFF](?![\uDC00-\uDFFF])|(?<![\uD800-\uDBFF])[\uDC00-\uDFFF]/u.test(value);
}

export function identifier(value: unknown, path = "$"): string {
  if (typeof value !== "string" || value.trim() === "" || new TextEncoder().encode(value).length > 256
    || /[\p{Cc}]/u.test(value) || !isUnicode(value)) {
    throw new ValidationError(path, "expected 1–256 UTF-8 bytes without control characters or lone surrogates");
  }
  return value;
}

const scalar = <T>(type: string, accepts: (value: unknown) => boolean) =>
  validator<T>({ type }, (value, path) => {
    if (!accepts(value)) throw new ValidationError(path, `expected ${type}`);
    return value as T;
  });

export const v = Object.freeze({
  string: () => scalar<string>("Unicode string", x => typeof x === "string" && isUnicode(x)),
  number: () => scalar<number>("finite number", x => typeof x === "number" && Number.isFinite(x)),
  boolean: () => scalar<boolean>("boolean", x => typeof x === "boolean"),
  null: () => scalar<null>("null", x => x === null),
  timestamp: () => scalar<number>("UTC millisecond timestamp", x =>
    typeof x === "number" && Number.isSafeInteger(x) && x >= 0 && x <= 253_402_300_799_999),
  int64: () => scalar<bigint>("signed int64 bigint", x => typeof x === "bigint"
    && x >= -(1n << 63n) && x < (1n << 63n)),
  literal: <const T extends string | number | boolean | null>(literal: T): Validator<T> => {
    if (typeof literal === "number" && !Number.isFinite(literal)) throw new ValidationError("$", "invalid literal");
    if (typeof literal === "string" && !isUnicode(literal)) throw new ValidationError("$", "invalid literal");
    return validator({ type: "literal", value: literal }, (value, path) => {
      if (value !== literal) throw new ValidationError(path, "unexpected literal");
      return literal;
    });
  },
  optional: <T>(inner: Validator<T>): Validator<T | undefined> => validator(
    { type: "optional", value: inner.description },
    (value, path, depth) => value === undefined ? undefined : inner._parse(value, path, depth + 1)),
  array: <T>(inner: Validator<T>): Validator<readonly T[]> => validator(
    { type: "array", value: inner.description }, (value, path, depth) => {
      if (!Array.isArray(value) || value.length > 10_000) throw new ValidationError(path, "expected array of at most 10000 items");
      const items = Array.from(value, (item, i) => inner._parse(item, `${path}[${i}]`, depth + 1));
      if (items.some(item => item === undefined)) throw new ValidationError(path, "undefined array entries are not JSON values");
      return Object.freeze(items);
    }),
  object: <const S extends Shape>(fields: S): Validator<ObjectValue<S>> => {
    const shape = Object.freeze({ ...plainObject(fields) }) as S;
    return validator({ type: "object", fields: Object.freeze(Object.fromEntries(
      Object.entries(shape).map(([key, field]) => [key, field.description]))) }, (value, path, depth) => {
      const object = plainObject(value, path);
      for (const key of Object.keys(object)) {
        if (!Object.hasOwn(shape, key)) throw new ValidationError(`${path}.${key}`, "unknown field");
      }
      const entries = Object.entries(shape).flatMap(([key, field]) => {
        const parsed = field._parse(Object.hasOwn(object, key) ? object[key] : undefined, `${path}.${key}`, depth + 1);
        return parsed === undefined ? [] : [[key, parsed]];
      });
      return Object.freeze(Object.fromEntries(entries)) as ObjectValue<S>;
    });
  },
  union: <const V extends readonly [Validator<unknown>, ...Validator<unknown>[]]>(...choices: V): Validator<Infer<V[number]>> => {
    if (choices.length === 0) throw new ValidationError("$", "union needs at least one validator");
    const members = Object.freeze([...choices]);
    return validator({ type: "union", values: Object.freeze(members.map(c => c.description)) }, (value, path, depth) => {
      for (const choice of members) {
        try { return choice._parse(value, path, depth + 1) as Infer<V[number]>; }
        catch (error) { if (!(error instanceof ValidationError)) throw error; }
      }
      throw new ValidationError(path, "value does not match any union member");
    });
  },
});
