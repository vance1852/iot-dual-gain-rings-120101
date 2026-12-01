// TCP 线协议：载荷为 UTF-8 换行分隔 JSON，分片边界没有消息含义。
// 每次连接是一个会话（session 为来源局部键），断线重连后按新会话继续。
// 纯函数部分可直接消费 fixtures/wire.json 的十六进制分片，也可消费实时 socket 字节。

export function decodeSessions(wireSessions) {
  return wireSessions.map((chunks, sessionIndex) => {
    const bytes = Buffer.concat(chunks.map((chunk) => Buffer.from(chunk, 'hex')));
    return {
      sessionIndex,
      frames: decodeFrames(bytes),
      bytes: bytes.toString('utf8'),
    };
  });
}

export function decodeFrames(buffer) {
  const text = buffer.toString('utf8');
  const lines = text.split('\n');
  // 最后一个换行后的空串不是消息；无结尾换行时最后一段也视为完整消息。
  if (lines.length && lines[lines.length - 1] === '') lines.pop();
  const frames = [];
  for (const [index, line] of lines.entries()) {
    if (line === '') continue;
    try {
      frames.push(JSON.parse(line));
    } catch (error) {
      throw new Error(`第 ${index} 帧不是合法 JSON：${error.message}`);
    }
  }
  return frames;
}

// 增量帧重组器：喂入任意到达的 Buffer，按换行吐出完整帧。
export function createFrameAssembler(onFrame) {
  let carry = '';
  return {
    push(chunk) {
      carry += chunk.toString('utf8');
      let newline = carry.indexOf('\n');
      while (newline >= 0) {
        const line = carry.slice(0, newline);
        carry = carry.slice(newline + 1);
        if (line !== '') onFrame(JSON.parse(line));
        newline = carry.indexOf('\n');
      }
    },
    flush() {
      if (carry === '') return;
      const line = carry;
      carry = '';
      onFrame(JSON.parse(line));
    },
  };
}

export function encodeFrame(frame) {
  return Buffer.from(`${JSON.stringify(frame)}\n`, 'utf8');
}

// 把解码后的会话帧整理成按通道分组的设备记录流，保留来源会话标记。
export function ingestSessions(wireSessions) {
  const decoded = decodeSessions(wireSessions);
  const envelopes = [];
  for (const session of decoded) {
    session.frames.forEach((frame, frameIndex) => {
      if (frame.channel !== 'events') {
        throw new Error(`未知通道 ${frame.channel}`);
      }
      envelopes.push({
        session: frame.session,
        sessionIndex: session.sessionIndex,
        frameIndex,
        record: frame.record,
      });
    });
  }
  return { envelopes, sessionCount: decoded.length };
}
