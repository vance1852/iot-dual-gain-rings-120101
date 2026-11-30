import test from 'node:test';
import assert from 'node:assert/strict';
import { connect, createServer } from 'node:net';
import { once } from 'node:events';
import { readFile } from 'node:fs/promises';

test('重连时能够原样取得两个合成报文流', async () => {
  const sessions = JSON.parse(await readFile('fixtures/wire.json', 'utf8'));
  let index = 0;
  const relay = createServer(socket => {
    const chunks = sessions[index++];
    for (const chunk of chunks) socket.write(Buffer.from(chunk, 'hex'));
    socket.end();
  });
  relay.listen({host:'127.0.0.1', port:0});
  await once(relay, 'listening');
  try {
    const {port} = relay.address();
    for (const chunks of sessions) {
      const observed = [];
      const client = connect({host:'127.0.0.1',port});
      for await (const buffer of client) observed.push(buffer);
      assert.equal(Buffer.concat(observed).toString('hex'), chunks.join(''));
    }
    assert.equal(index, sessions.length);
  } finally {
    relay.close();
    await once(relay, 'close');
  }
});
