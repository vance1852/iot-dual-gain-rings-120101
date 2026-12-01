import test from 'node:test';
import assert from 'node:assert/strict';
import { connect, createServer } from 'node:net';
import { once } from 'node:events';
import { readFile } from 'node:fs/promises';
import { VirtualHead, attachHeadSocket } from './device.mjs';
import { AcquisitionService } from './collector.mjs';
import { runSession, reconnectHead, runWithAdequateQuota } from './live.mjs';
import { createFrameAssembler, decodeSessions, encodeFrame, ingestSessions } from './wire.mjs';

const records = JSON.parse(await readFile(new URL('./fixtures/records.json', import.meta.url)));
const edges = records.events.filter((event) => ['edge', 'temperature'].includes(event.kind));

function headWith() {
  return new VirtualHead(records.head, { samples: records.samples, scenarioEvents: edges });
}

test('线协议：十六进制分片重组为换行 JSON，分片边界无消息含义', async () => {
  const wire = JSON.parse(await readFile(new URL('./fixtures/wire.json', import.meta.url)));
  const sessions = decodeSessions(wire);
  assert.equal(sessions.length, 2);
  assert.equal(sessions[0].frames.length + sessions[1].frames.length, 11);
  const ingested = ingestSessions(wire);
  assert.equal(ingested.sessionCount, 2);
  assert.equal(ingested.envelopes[0].record.kind, 'edge');
  assert.equal(ingested.envelopes[0].session, 'trig');
});

test('增量重组器跨任意分片边界吐出完整帧', () => {
  const frames = [];
  const assembler = createFrameAssembler((frame) => frames.push(frame));
  const payload = Buffer.concat([
    encodeFrame({ a: 1 }),
    encodeFrame({ b: 2 }),
  ]);
  // 从中间随机切成三片。
  assembler.push(payload.subarray(0, 7));
  assembler.push(payload.subarray(7, 20));
  assembler.push(payload.subarray(20));
  assembler.flush();
  assert.deepEqual(frames, [{ a: 1 }, { b: 2 }]);
});

test('虚拟头：锁存-回读-释放全链路，回读带原始计数与槽位', () => {
  const head = headWith();
  for (let tick = records.samples.ticks[0]; tick <= 20; tick += 1) head.step();
  const [hold] = head.handleCommand({ cmd: 'hold', lane: 'hi', range: [11, 20], requestTick: 15, dedupKey: 'e1' });
  assert.equal(hold.kind, 'hold');
  const [read] = head.handleCommand({ cmd: 'read', lane: 'hi', range: [11, 20] });
  assert.equal(read.kind, 'read');
  assert.equal(read.points.length, 9);
  assert.equal(read.lost.length, 0);
  assert.deepEqual(read.points.find((point) => point.tick === 16), { tick: 16, slot: 0, rawCount: 4095 });
  const [release] = head.handleCommand({ cmd: 'release', id: hold.id });
  assert.equal(release.kind, 'release');
});

test('未锁存区间回读被拒，不能凭空取证据', () => {
  const head = headWith();
  for (let tick = records.samples.ticks[0]; tick <= 20; tick += 1) head.step();
  const [reply] = head.handleCommand({ cmd: 'read', lane: 'hi', range: [11, 20] });
  assert.equal(reply.kind, 'read-rejected');
  assert.equal(reply.reason, 'range-not-latched');
});

test('采集服务：触发即申请两路锁存，重复触发不重复占用', () => {
  const head = headWith();
  const service = new AcquisitionService(records.head);
  service.attachLocal(head);
  service.ingest({ kind: 'edge', tick: 15, id: 'e1' });
  service.ingest({ kind: 'edge', tick: 15, id: 'e1' }); // 重复
  assert.equal(service.order.length, 1);
  const event = service.eventsById.get('e1');
  assert.deepEqual(event.duplicateTicks, [15]);
  const holds = service.snapshot().holds.filter((hold) => hold.eventId === 'e1');
  assert.equal(holds.length, 2); // hi + lo 各一
  assert.deepEqual([...new Set(holds.map((hold) => hold.dedupKey))], ['e1']);
});

test('配额耗尽拒绝长异常锁存，但后续事件照常处理（不阻断）', () => {
  const smallHead = { ...records.head, holdSamples: 9 };
  const head = new VirtualHead(smallHead, { samples: records.samples, scenarioEvents: edges });
  const service = new AcquisitionService(smallHead);
  service.attachLocal(head);
  service.ingest({ kind: 'edge', tick: 15, id: 'e1' }); // hi 占满 9，lo 被拒
  service.ingest({ kind: 'edge', tick: 25, id: 'e3' }); // 后续事件仍登记
  const e1 = service.eventsById.get('e1');
  assert.equal(e1.lanes.hi.rejection, undefined);
  assert.equal(e1.lanes.lo.rejection.reason, 'hold-quota-exhausted');
  assert.ok(service.eventsById.has('e3'));
});

test('实时运行器：整窗落环后回读，时限内取得完整原计数', () => {
  const result = runSession({ head: records.head, samples: records.samples, scenarioEvents: edges });
  const e1 = result.snapshot.events.find((event) => event.id === 'e1');
  for (const lane of ['hi', 'lo']) {
    const read = e1.lanes[lane].reads[0];
    assert.equal(read.points.length, 9);
    assert.deepEqual(read.lost, []);
    assert.equal(e1.lanes[lane].deadlineStatus, 'met');
  }
});

test('回读时限：未在 readDue 内回读的支路记 missed 而不是伪造证据', () => {
  const result = runSession({ head: records.head, samples: records.samples, scenarioEvents: edges });
  const missed = result.snapshot.missedDeadlines.map((entry) => `${entry.eventId}:${entry.lane}`);
  // 配额（22）只够 e1 两路；e2/e3 无锁存，时限到期记错过。
  assert.ok(missed.includes('e2:hi'));
  assert.ok(missed.includes('e3:lo'));
  const e3 = result.snapshot.events.find((event) => event.id === 'e3');
  assert.ok(e3.notes.some((note) => note.code === 'readback-deadline-missed'));
});

test('TCP 回环：采集头经 socket 接受指令并返回行 JSON，重连为独立会话', async () => {
  const head = headWith();
  for (let tick = records.samples.ticks[0]; tick <= 20; tick += 1) head.step();
  const server = createServer((socket) => attachHeadSocket(head, socket));
  server.listen({ host: '127.0.0.1', port: 0 });
  await once(server, 'listening');
  try {
    const { port } = server.address();
    const frames = await roundTrip(port, encodeFrame({ cmd: 'hold', lane: 'hi', range: [11, 20], dedupKey: 'e1' }));
    assert.equal(frames[0].kind, 'hold');
    const reads = await roundTrip(port, encodeFrame({ cmd: 'read', lane: 'hi', range: [11, 20] }));
    assert.equal(reads[0].points.length, 9);
  } finally {
    server.close();
    await once(server, 'close');
  }
});

test('重接采集头：新会话独立采集，历史会话证据保留', () => {
  const config = { head: records.head, samples: records.samples, scenarioEvents: edges };
  const first = runSession(config, { label: 'session-0' });
  const sessions = reconnectHead([first], config);
  assert.equal(sessions.length, 2);
  assert.notEqual(sessions[0], sessions[1]);
  assert.equal(sessions[0].snapshot.events.length, sessions[1].snapshot.events.length);
});

test('配额充足时三个事件两路窗口均在时限内完整回读，无错过时限', () => {
  const result = runWithAdequateQuota(records);
  assert.equal(result.snapshot.missedDeadlines.length, 0);
  for (const event of result.snapshot.events) {
    for (const lane of ['hi', 'lo']) {
      const read = event.lanes[lane].reads[0];
      assert.ok(read, `${event.id}/${lane} 应有回读`);
      assert.equal(read.points.length, records.head.pre + records.head.post);
      assert.deepEqual(read.lost, []);
      assert.equal(event.lanes[lane].deadlineStatus, 'met');
    }
  }
});

async function roundTrip(port, payload) {
  const socket = connect({ host: '127.0.0.1', port });
  const frames = [];
  const assembler = createFrameAssembler((frame) => frames.push(frame));
  socket.on('data', (chunk) => assembler.push(chunk));
  socket.write(payload);
  await once(socket, 'data');
  socket.end();
  assembler.flush();
  await once(socket, 'end');
  return frames;
}
