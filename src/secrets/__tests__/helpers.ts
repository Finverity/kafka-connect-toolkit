import type { AxiosInstance } from 'axios';
import { vi } from 'vitest';

export interface FakeHttpClient {
  client: AxiosInstance;
  get: ReturnType<typeof vi.fn>;
  post: ReturnType<typeof vi.fn>;
}

/** An AxiosInstance stand-in whose get/post are vi.fn mocks. */
export const createFakeHttpClient = (): FakeHttpClient => {
  const get = vi.fn();
  const post = vi.fn();
  return { client: { get, post } as unknown as AxiosInstance, get, post };
};

/** Sets env vars for one test and returns a restore function. */
export const withEnv = (values: Record<string, string | undefined>): (() => void) => {
  const previous = Object.fromEntries(Object.keys(values).map((key) => [key, process.env[key]]));
  const apply = (entries: Record<string, string | undefined>): void => {
    for (const [key, value] of Object.entries(entries)) {
      if (value === undefined) delete process.env[key];
      else process.env[key] = value;
    }
  };
  apply(values);
  return () => apply(previous);
};
