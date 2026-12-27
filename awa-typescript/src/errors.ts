/** The job is outside Awa's limits, or has a value Awa can't store unchanged. Nothing was sent. */
export class InvalidJobError extends Error {
  override readonly name = "InvalidJobError";
}

/**
 * A job with the same unique key already holds it. Inside a transaction this aborts it, as any
 * failed statement does; use a savepoint around the insert to carry on.
 */
export class DuplicateJobError extends Error {
  override readonly name = "DuplicateJobError";
}
