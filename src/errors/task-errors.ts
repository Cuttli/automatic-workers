export function unnamedClass() {
  return new TypeError("Give the @multi_threaded class a name so workers can find it.");
}

export function invalidDecoratorTarget() {
  return new TypeError(
    "Apply @multi_threaded to a named class or a public static async method with a string name.",
  );
}

export function invalidDecoratorCall() {
  return new TypeError("Use @multi_threaded on a class or a public static async method.");
}

export function invalidMapMethod() {
  return new TypeError(
    "mapWorkers requires a decorated static async method. Pass the method reference, such as App.hashFile.",
  );
}

export function invalidBlockingMethod() {
  return new TypeError(
    "spawn_blocking requires a synchronous static method from a @multi_threaded class. Pass the method reference and its arguments separately.",
  );
}

export function invalidScheduleArguments() {
  return new TypeError(
    "Pass the arguments to schedule as an array. Use [] for a method with no arguments.",
  );
}

export function unregisteredScheduleMethod() {
  return new TypeError(
    "schedule requires a registered method. Pass a static method reference from a @multi_threaded class.",
  );
}

export function invalidKey() {
  return new TypeError("The scheduling key must be a string.");
}

export function nestedKey() {
  return new Error(
    "Submit keyed work from the coordinator. A nested job could wait on its own parent.",
  );
}

export function invalidPriority() {
  return new TypeError('Task priority must be "high", "normal", or "low".');
}

export function invalidSignal() {
  return new TypeError("Task signal must be an AbortSignal, such as controller.signal.");
}

export function ambiguousRegisteredClass(name: string, module: string) {
  return new TypeError(
    `Multiple @multi_threaded classes named ${name} are registered in ${module}. Give each class a unique name.`,
  );
}

export function ambiguousExport(className: string, module: string) {
  return new TypeError(
    `Multiple exported classes are named ${className} in ${module}. Export the intended class under that name.`,
  );
}

export function missingClass(className: string, module: string) {
  return new TypeError(
    `Could not find @multi_threaded class ${className} in ${module}. Check the module path and class name.`,
  );
}

export function missingBlockingMethod(className: string, method: string) {
  return new TypeError(
    `Cannot run ${className}.${method} on a blocking worker. Register it as a synchronous static method on a @multi_threaded class.`,
  );
}

export function missingRegularMethod(className: string, method: string) {
  return new TypeError(
    `Cannot run ${className}.${method} on a regular worker. Use @multi_threaded on the static async method or its class.`,
  );
}
