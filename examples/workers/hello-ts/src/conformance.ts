// Conformance worker: the worker-under-test contract of docs/protocol/worker-v1.md ("Conformance suite").
// It is built on the TypeScript SDK and wired to the five tasks the conformance runner drives.
import { setTimeout as delay } from "node:timers/promises"

import {
  NonRetryableError,
  RetryError,
  defineTask,
  jsonLogger,
  runWorker,
} from "@cellodotdev/cello-sdk"

const logger = jsonLogger({ write: (line) => process.stdout.write(line) })

const echo = defineTask({ name: "echo", handler: (input: unknown) => input })

const fail = defineTask({
  name: "fail",
  handler: () => {
    throw new Error("boom")
  },
})

const fatal = defineTask({
  name: "fatal",
  handler: () => {
    throw new NonRetryableError("fatal")
  },
})

const flaky = defineTask({
  name: "flaky",
  handler: (_input, ctx) => {
    if (ctx.task.attempt === 1) throw new RetryError("flaky", { countAttempt: true })
    return { attempt: ctx.task.attempt }
  },
})

// The handler ends at once when its signal aborts.
const sleep = defineTask({
  name: "sleep",
  input: (value: unknown) => {
    const seconds = (value as { seconds?: unknown } | null)?.seconds
    if (typeof seconds !== "number") throw new Error("seconds must be a number")
    return { seconds }
  },
  handler: async ({ seconds }, ctx) => {
    try {
      await delay(seconds * 1000, undefined, { signal: ctx.signal })
    } catch {
      throw ctx.signal.reason
    }
    return { slept: seconds }
  },
})

// One registration with capacity 1: the runner expects exactly one worker, so no concurrency.
process.exit(
  await runWorker({ capacity: 1, logger }, (worker) => {
    worker.register(echo).register(fail).register(fatal).register(flaky).register(sleep)
  })
)
