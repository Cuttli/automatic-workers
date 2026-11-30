import { registerMapper } from "../tasks/mapWorkers.ts";
import { scheduleMap } from "../scheduler/map.ts";
import {
  moduleKey,
  originalWorkerMethod,
  registerMethodTarget,
  registerWorkerClass,
  registerWorkerMethod,
  workerRuntime,
} from "../runtime/registry.ts";
import { taskRunner } from "../scheduler/shared-pool.ts";

type Method<This, Args extends unknown[], Result> = (this: This, ...args: Args) => Promise<Result>;
type Context<This, Args extends unknown[], Result> = ClassMethodDecoratorContext<
  This,
  Method<This, Args, Result>
>;

interface TaskDecorator {
  (type: Function, context: ClassDecoratorContext): void;
  <This extends Function, Args extends unknown[], Result>(
    method: Method<This, Args, Result>,
    context: Context<This, Args, Result>,
  ): Method<This, Args, Result>;
}

const asyncFunctionPrototype = Object.getPrototypeOf(async function () {});

function bindMethod(module: string, name: string, original: Function) {
  let className: string;

  function wrapped(...args: unknown[]) {
    return taskRunner().run(module, className, name, args);
  }

  registerWorkerMethod(wrapped, original);
  registerMapper(wrapped, (inputs, options) =>
    scheduleMap(taskRunner(), module, className, name, inputs, options),
  );

  return {
    wrapped,
    setOwner(label: string | undefined, type: Function) {
      if (!label) throw new TypeError("@multi_threaded requires a named class");

      registerWorkerClass(module, label, type);
      className = label;
      registerMethodTarget(wrapped, {
        module,
        className,
        owner: type,
        method: name,
        blocking: false,
      });
    },
  };
}

function applyDecorator(
  module: string,
  value: Function,
  context: ClassDecoratorContext | ClassMethodDecoratorContext<Function>,
): Function | void {
  if (context.kind === "class") {
    const className = context.name;

    if (!className) throw new TypeError("@multi_threaded requires a named class");

    registerWorkerClass(module, className, value);

    // Reading descriptors keeps static getters lazy. A native async method has a
    // distinct prototype, so synchronous helpers keep their original return types.
    for (const name of Object.getOwnPropertyNames(value)) {
      if (name === "main") continue;

      const descriptor = Object.getOwnPropertyDescriptor(value, name)!;
      const method: unknown = descriptor.value;

      if (descriptor.enumerable || typeof method !== "function") continue;

      const prototype = Object.getPrototypeOf(method);

      if (prototype === Function.prototype && !originalWorkerMethod(method)) {
        registerMethodTarget(method, {
          module,
          className,
          owner: value,
          method: name,
          blocking: true,
        });
      }

      if (prototype !== asyncFunctionPrototype) continue;

      const binding = bindMethod(module, name, method);

      binding.setOwner(context.name, value);
      Object.defineProperty(value, name, { ...descriptor, value: binding.wrapped });
    }

    return;
  }

  if (
    context.kind !== "method" ||
    !context.static ||
    context.private ||
    typeof context.name !== "string"
  ) {
    throw new TypeError(
      "@multi_threaded requires a class or a public static method with a string name",
    );
  }

  const binding = bindMethod(module, context.name, value);

  // A method decorator receives the declaring class as its initializer's receiver.
  context.addInitializer(function (this: Function) {
    binding.setOwner(Object.getOwnPropertyDescriptor(this, "name")?.value, this);
  });

  return binding.wrapped;
}

/**
 * Put this on a named class in your Bun entry module to schedule its public static
 * async methods on workers. The class's `main` method stays on the caller.
 * Synchronous static methods remain directly callable and can be passed to `spawnBlocking`.
 *
 * @example
 * ```ts
 * @multi_threaded
 * class App {
 *   static async double(n: number) { return n * 2; }
 * }
 * if (import.meta.main) console.log(await App.double(21));
 * ```
 */
export function multi_threaded(type: Function, context: ClassDecoratorContext): void;
/**
 * Place on one public static async method in the entry module to schedule calls
 * to that method on workers. Its arguments and return value must support structured cloning.
 */
export function multi_threaded<This extends Function, Args extends unknown[], Result>(
  method: Method<This, Args, Result>,
  context: Context<This, Args, Result>,
): Method<This, Args, Result>;
/**
 * Create a class or static method decorator for a module outside the app entry point.
 *
 * @param module - Pass `import.meta.url` from the file that declares the class.
 * @returns A decorator bound to the module that workers should import.
 */
export function multi_threaded(module: string): TaskDecorator;
export function multi_threaded(
  value: string | Function,
  context?: ClassDecoratorContext | ClassMethodDecoratorContext<Function>,
): Function | void {
  if (typeof value === "string") {
    return (
      target: Function,
      targetContext: ClassDecoratorContext | ClassMethodDecoratorContext<Function>,
    ) => applyDecorator(moduleKey(value), target, targetContext);
  }

  if (!context)
    throw new TypeError("Use @multi_threaded on a class or a public static async method");

  return applyDecorator(moduleKey(workerRuntime?.entryModule ?? Bun.main), value, context);
}
