import type { AnyRouter, ProcedureType } from '@trpc/server';
import { observable } from '@trpc/server/observable';
import { transformResult } from '@trpc/server/unstable-core-do-not-import';
import type { BatchLoader } from '../internals/dataLoader';
import { dataLoader } from '../internals/dataLoader';
import {
  allAbortSignals,
  raceAbortSignalsWithCleanup,
} from '../internals/signals';
import type { NonEmptyArray } from '../internals/types';
import { TRPCClientError } from '../TRPCClientError';
import type { HTTPBatchLinkOptions } from './HTTPBatchLinkOptions';
import {
  isBatchSizeError,
  operationWeight,
  splitBatch,
  utf8ByteLength,
} from './internals/batchSplit';
import type { HTTPResult } from './internals/httpUtils';
import {
  getBody,
  getUrl,
  jsonHttpRequester,
  resolveHTTPLinkOptions,
} from './internals/httpUtils';
import type { AugmentedOperationContext, Operation, TRPCLink } from './types';

/**
 * A terminating link that batches calls made in the same tick into one HTTP
 * request.
 *
 * @see https://trpc.io/docs/client/links/httpBatchLink
 */
export function httpBatchLink<TRouter extends AnyRouter>(
  opts: HTTPBatchLinkOptions<TRouter['_def']['_config']['$types']>,
): TRPCLink<
  TRouter,
  // its callbacks may read the fields added to `OperationContext`
  { context: AugmentedOperationContext }
> {
  const resolvedOpts = resolveHTTPLinkOptions(opts);
  const maxURLLength = opts.maxURLLength ?? Infinity;
  const maxBodySize = opts.maxBodySize ?? Infinity;
  const maxItems = opts.maxItems ?? Infinity;

  return () => {
    const batchLoader = (
      type: ProcedureType,
    ): BatchLoader<Operation, HTTPResult> => {
      return {
        pack: 'first-fit',
        validate(batchOps) {
          if (
            maxURLLength === Infinity &&
            maxBodySize === Infinity &&
            maxItems === Infinity
          ) {
            // escape hatch for quick calcs
            return true;
          }
          if (batchOps.length > maxItems) {
            return false;
          }
          if (batchOps.length === 1) {
            // Nothing can be split further. Sending a call that is over the
            // limit keeps it working instead of rejecting the whole screen.
            return true;
          }
          const path = batchOps.map((op) => op.path).join(',');
          const inputs = batchOps.map((op) => op.input);

          if (maxBodySize !== Infinity) {
            const body = getBody({
              ...resolvedOpts,
              type,
              path,
              inputs,
              signal: null,
            });
            if (
              typeof body === 'string' &&
              utf8ByteLength(body) > maxBodySize
            ) {
              return false;
            }
          }

          const url = getUrl({
            ...resolvedOpts,
            type,
            path,
            inputs,
            signal: null,
          });

          return url.length <= maxURLLength;
        },
        async fetch(batchOps) {
          const fetchBatch = async (
            ops: Operation[],
          ): Promise<HTTPResult[]> => {
            const path = ops.map((op) => op.path).join(',');
            const inputs = ops.map((op) => op.input);
            const signal = allAbortSignals(...ops.map((op) => op.signal));

            const res = await jsonHttpRequester({
              ...resolvedOpts,
              path,
              inputs,
              type,
              headers() {
                if (!opts.headers) {
                  return {};
                }
                if (typeof opts.headers === 'function') {
                  return opts.headers({
                    opList: ops as NonEmptyArray<Operation>,
                  });
                }
                return opts.headers;
              },
              signal,
            });

            const split = splitBatch(ops, operationWeight);
            if (split && isBatchSizeError({ json: res.json, meta: res.meta })) {
              const [first, second] = split;
              const [firstResults, secondResults] = await Promise.all([
                fetchBatch(first),
                fetchBatch(second),
              ]);
              return [...firstResults, ...secondResults];
            }

            const resJSON = Array.isArray(res.json)
              ? res.json
              : ops.map(() => res.json);
            return resJSON.map((item) => ({
              meta: res.meta,
              json: item,
            }));
          };

          return fetchBatch(batchOps);
        },
      };
    };

    const query = dataLoader(batchLoader('query'));
    const mutation = dataLoader(batchLoader('mutation'));

    const loaders = { query, mutation };
    return ({ op }) => {
      return observable((observer) => {
        /* istanbul ignore if -- @preserve */
        if (op.type === 'subscription') {
          throw new Error(
            'Subscriptions are unsupported by `httpLink` - use `httpSubscriptionLink` or `wsLink`',
          );
        }
        const ac = new AbortController();
        const { signal, cleanup } = raceAbortSignalsWithCleanup(
          op.signal,
          ac.signal,
        );
        const loader = loaders[op.type];
        const promise = loader.load({
          ...op,
          signal,
        });

        let isDone = false;
        let _res = undefined as HTTPResult | undefined;
        promise
          .then((res) => {
            isDone = true;
            _res = res;
            const transformed = transformResult(
              res.json,
              resolvedOpts.transformer.output,
            );

            if (!transformed.ok) {
              observer.error(
                TRPCClientError.from(transformed.error, {
                  meta: res.meta,
                }),
              );
              return;
            }
            observer.next({
              context: res.meta,
              result: transformed.result,
            });
            observer.complete();
          })
          .catch((err) => {
            isDone = true;
            observer.error(
              TRPCClientError.from(err, {
                meta: _res?.meta,
              }),
            );
          });

        return () => {
          if (!isDone) {
            ac.abort();
          }
          cleanup();
        };
      });
    };
  };
}
