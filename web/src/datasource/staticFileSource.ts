import { parseGraphPayload } from './contract';
import { GraphLoadError } from './errors';
import type { GraphSource } from './source';

type Fetch = (input: string, init?: RequestInit) => Promise<Response>;

/** Loads the whole graph from one JSON file. `fetchFn` is injectable for tests. */
export function createStaticFileSource(
  url: string,
  fetchFn: Fetch = (input, init) => fetch(input, init),
): GraphSource {
  return {
    async load(signal) {
      let response: Response;
      try {
        response = await fetchFn(url, { signal });
      } catch (err) {
        if (signal.aborted) throw err; // cancelled by us (unmount/retry): not a failure
        throw new GraphLoadError('network', `Could not reach ${url}.`, { cause: err });
      }
      if (!response.ok) {
        throw new GraphLoadError('http', `${url} returned HTTP ${response.status}.`);
      }
      // A missing file in the Vite dev server comes back as index.html with status 200.
      if (!response.headers.get('content-type')?.includes('json')) {
        throw new GraphLoadError(
          'http',
          `${url} did not return JSON. Is the graph file missing? Run "npm run data:sync".`,
        );
      }
      let json: unknown;
      try {
        json = await response.json();
      } catch (err) {
        if (signal.aborted) throw err;
        throw new GraphLoadError('parse', `${url} is not valid JSON.`, { cause: err });
      }
      return parseGraphPayload(json);
    },
  };
}
