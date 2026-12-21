import { expect, test } from "vitest";
import { ping } from "./ping";

test("ping returns pong", () => {
  expect(ping()).toBe("pong");
});
