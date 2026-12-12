import assert from "node:assert/strict";
import { test } from "node:test";
import { stripVTControlCharacters } from "node:util";

import { main } from "../dist/commands/config/options/main.js";

interface RetryOptions {
  /**
   * How long to wait before retrying.
   *
   * @defaultValue `1000`
   */
  delayMs?: number;
  /** @defaultValue `3` */
  "max-attempts"?: number;
  fallback?: RetryOptions;
  backoff?: {
    /** Multiply the delay after each retry. */
    factor?: number;
  };
}

declare class Logger {
  /** Internal state. */
  enabled: boolean;
}

declare global {
  namespace GraphileConfig {
    interface Preset {
      example?: {
        /** Number of concurrent tasks. */
        concurrency?: number;
        /** Options for the queue. */
        queue?: {
          /** Retry failed tasks. */
          retry?: RetryOptions;
          history?: RetryOptions[];
          callback?: {
            (): void;
            /** Internal state. */
            enabled: boolean;
          };
          logger?: Logger;
        };
      };
    }
  }
}

test("config options documents nested settings under their full paths", () => {
  const markdown = stripVTControlCharacters(
    main({ filename: import.meta.filename, scope: "example" }),
  );
  assert.ok(
    markdown.includes(
      "### example.concurrency\n\nType: `number | undefined`\n\nNumber of concurrent tasks.",
    ),
  );
  assert.match(
    markdown,
    /### example\.queue\n\nType: \n```ts\n\{\n {2}retry\?: RetryOptions;/,
  );
  assert.match(
    markdown,
    /Options for the queue\.\n\n#### example\.queue\.retry\n/,
  );
  assert.ok(
    markdown.includes(
      "##### example.queue.retry.delayMs\n\nType: `number | undefined`  \nDefault value: `1000`\n\nHow long to wait before retrying.",
    ),
  );
  assert.match(
    markdown,
    /^##### example\.queue\.retry\.max-attempts\n\nType: .*\nDefault value: `3`$/m,
  );
  assert.doesNotMatch(
    markdown,
    /^#+ .+\.(fallback|history|callback|logger)\b/m,
  );
  assert.doesNotMatch(markdown, /example\.queue\.retry\.backoff\.factor/);
});
