export class S3ValidatorError extends Error {
  constructor(code, message, details = {}) {
    super(message);
    this.name = "S3ValidatorError";
    this.code = code;
    this.details = details;
  }
}

export class CapacityExceeded extends S3ValidatorError {
  constructor(details = {}) {
    super("CAPACITY_EXCEEDED", "Resource budget exceeded", details);
    this.name = "CapacityExceeded";
  }
}

export class FenceRejected extends S3ValidatorError {
  constructor(code, message, details = {}) {
    super(code, message, details);
    this.name = "FenceRejected";
  }
}

export function isFenceRejected(error) {
  return error instanceof FenceRejected;
}
