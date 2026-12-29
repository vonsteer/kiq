/** The default of Bull's and BullMQ's type parameters, so code that never set them still compiles. */
// biome-ignore lint/suspicious/noExplicitAny: has to match the libraries kiq replaces
export type Untyped = any;
