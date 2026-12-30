export class JobProError extends Error {
  public constructor(message: string, options?: ErrorOptions) {
    super(message, options)
    this.name = this.constructor.name
  }
}

export class InvalidJobMessageError extends JobProError { }

export class JobDispatchError extends JobProError { }

export class JobProcessorRegistrationError extends JobProError { }
