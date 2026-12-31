import { useEffect, useState, useSyncExternalStore } from "react";
import type { Readable } from "../live/store";

export function useReadable<T>(readable: Readable<T>): T {
  return useSyncExternalStore(readable.subscribe, readable.getSnapshot);
}

/** Calls `read` every `ms` and returns the last answer, for values that change with time alone. */
export function useEvery<T>(ms: number, read: () => T): T {
  const [value, setValue] = useState(read);
  useEffect(() => {
    const timer = setInterval(() => setValue(read()), ms);
    return () => clearInterval(timer);
  }, [ms, read]);
  return value;
}
