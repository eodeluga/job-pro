class JobProError extends Error {
  public constructor(message: string) {
    super(message)
    this.name = this.constructor.name
  }
}

class InvalidJobMessageError extends JobProError { }

class JobDispatchError extends JobProError { }

class JobProcessorRegistrationError extends JobProError { }

export {
  InvalidJobMessageError,
  JobDispatchError,
  JobProcessorRegistrationError,
  JobProError,
}
