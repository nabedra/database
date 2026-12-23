/** A number of an event with a fraction or an exponent, kept with every digit it was sent with. */
export class Decimal {
  readonly #text: string

  constructor(value: string | number | bigint) {
    const text = String(value)
    if (!/^-?(?:0|[1-9]\d*)(?:\.\d+)?(?:[eE][+-]?\d+)?$/.test(text)) throw new TypeError("Expected a decimal number, such as new Decimal(\"12.50\")")
    this.#text = text
  }

  /** The digits as they were given. */
  toString(): string { return this.#text }
  toNumber(): number { return Number(this.#text) }
}
