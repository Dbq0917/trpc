import { testServerAndClientResource } from '@trpc/client/__tests__/testClientResource';
import { httpBatchLink, httpBatchStreamLink } from '@trpc/client';
import { initTRPC } from '@trpc/server';
import { z } from 'zod';

const t = initTRPC.create();

const links = [
  ['httpBatchLink', httpBatchLink],
  ['httpBatchStreamLink', httpBatchStreamLink],
] as const;

describe.each(links)('%s limits', (_name, link) => {
  test('a call larger than maxURLLength is sent instead of rejected', async () => {
    const router = t.router({
      item: t.procedure
        .input(z.object({ id: z.number() }))
        .query(({ input }) => input.id),
    });

    await using ctx = testServerAndClientResource(router, {
      client: (opts) => ({
        links: [link({ url: opts.httpUrl, maxURLLength: 40 })],
      }),
    });

    await expect(
      Promise.all([
        ctx.client.item.query({ id: 1 }),
        ctx.client.item.query({ id: 2 }),
      ]),
    ).resolves.toEqual([1, 2]);
  });

  test('packs a long input into at most three requests under 6000 bytes', async () => {
    const router = t.router({
      item: t.procedure
        .input(z.object({ id: z.number(), text: z.string() }))
        .query(({ input }) => input),
    });

    await using ctx = testServerAndClientResource(router, {
      client: (opts) => ({
        links: [link({ url: opts.httpUrl, maxURLLength: 6000 })],
      }),
    });

    const results = await Promise.all(
      Array.from({ length: 60 }, (_, id) =>
        ctx.client.item.query({
          id,
          text: id === 20 ? 'x'.repeat(3500) : 'y'.repeat(100),
        }),
      ),
    );

    expect(results).toEqual(
      Array.from({ length: 60 }, (_, id) => ({
        id,
        text: id === 20 ? 'x'.repeat(3500) : 'y'.repeat(100),
      })),
    );
    expect(ctx.onRequestSpy.mock.calls.length).toBeLessThanOrEqual(3);
    for (const call of ctx.onRequestSpy.mock.calls) {
      const request = call[0] as { url: string };
      expect(request.url.length).toBeLessThanOrEqual(6000);
    }
  });

  test('a batch the server rejects by size is split and retried', async () => {
    const router = t.router({
      item: t.procedure
        .input(z.object({ id: z.number() }))
        .query(({ input }) => input.id),
    });

    await using ctx = testServerAndClientResource(router, {
      server: {
        maxBatchSize: 40,
      },
      client: (opts) => ({
        links: [link({ url: opts.httpUrl })],
      }),
    });

    const results = await Promise.all(
      Array.from({ length: 60 }, (_, id) => ctx.client.item.query({ id })),
    );

    expect(results).toEqual(Array.from({ length: 60 }, (_, id) => id));
    expect(ctx.onRequestSpy.mock.calls.length).toBeLessThanOrEqual(3);
  });

  test('a POST batch keeps every body under maxBodySize', async () => {
    const router = t.router({
      item: t.procedure
        .input(z.object({ id: z.number(), text: z.string() }))
        .query(({ input }) => input),
    });

    await using ctx = testServerAndClientResource(router, {
      server: {
        allowMethodOverride: true,
        maxBodySize: 6000,
      },
      client: (opts) => ({
        links: [
          link({
            url: opts.httpUrl,
            methodOverride: 'POST',
            maxBodySize: 6000,
          }),
        ],
      }),
    });

    const results = await Promise.all(
      Array.from({ length: 60 }, (_, id) =>
        ctx.client.item.query({
          id,
          text: id === 20 ? 'x'.repeat(3000) : 'y'.repeat(100),
        }),
      ),
    );

    expect(results).toEqual(
      Array.from({ length: 60 }, (_, id) => ({
        id,
        text: id === 20 ? 'x'.repeat(3000) : 'y'.repeat(100),
      })),
    );
    for (const call of ctx.onRequestSpy.mock.calls) {
      const request = call[0] as { headers: { 'content-length'?: string } };
      expect(Number(request.headers['content-length'])).toBeLessThanOrEqual(
        6000,
      );
    }
  });
});

test('httpBatchStreamLink returns fast calls when a slow one is aborted', async () => {
  const router = t.router({
    wait: t.procedure
      .input(z.object({ id: z.number(), ms: z.number() }))
      .query(async ({ input }) => {
        await new Promise((resolve) => setTimeout(resolve, input.ms));
        return input.id;
      }),
  });

  await using ctx = testServerAndClientResource(router, {
    client: (opts) => ({
      links: [httpBatchStreamLink({ url: opts.httpUrl })],
    }),
  });

  const controller = new AbortController();
  const results = Promise.allSettled([
    ctx.client.wait.query({ id: 0, ms: 1000 }, { signal: controller.signal }),
    ctx.client.wait.query({ id: 1, ms: 0 }),
    ctx.client.wait.query({ id: 2, ms: 0 }),
    ctx.client.wait.query({ id: 3, ms: 0 }),
  ]);
  setTimeout(() => controller.abort(), 20);

  const settled = await results;
  expect(settled[0]).toMatchObject({ status: 'rejected' });
  expect(settled.slice(1)).toEqual([
    { status: 'fulfilled', value: 1 },
    { status: 'fulfilled', value: 2 },
    { status: 'fulfilled', value: 3 },
  ]);
});
