// 采集服务：通过 TCP 接入虚拟采集头，围绕触发维护锁存与回读。
// 职责边界：
//  - 触发到达即按最小前后窗申请锁存，同一触发 id 去重，不重复占用配额；
//  - 锁存确认、实际回读分别留痕，三者（触发/确认/回读）通过 holdId 串成可比较证据链；
//  - 回读截止 readDue 到期未读即记一次错过，不再假装拿到证据；
//  - 配额耗尽只拒绝该次申请，长异常不能阻断后续事件；
//  - 重连后按新会话继续，历史事件按会话归档，支持工程师重接采集头按新温度重新采集。

import { connect } from 'node:net';
import { createFrameAssembler, encodeFrame } from './wire.mjs';

export class AcquisitionService {
  constructor(head) {
    this.head = head; // head 参数（规程数值）
    this.eventsById = new Map();
    this.order = [];
    this.holdIndex = new Map(); // holdId -> 证据链节点
    this.missedDeadlines = [];
    this.sessionId = 0;
    this.transport = null;
  }

  // 直连内存中的 VirtualHead（测试用，避免真实 socket 的非确定性）。
  attachLocal(virtualHead) {
    this.virtualHead = virtualHead;
    this.transport = {
      send: (command) => {
        for (const reply of virtualHead.handleCommand(command)) this.ingest(reply);
      },
    };
  }

  attachSocket(socket, sessionLabel = `tcp-${this.sessionId}`) {
    this.sessionId += 1;
    const assembler = createFrameAssembler((frame) => this.ingest(frame));
    socket.on('data', (chunk) => assembler.push(chunk));
    socket.on('end', () => assembler.flush());
    this.transport = {
      send: (command) => socket.write(encodeFrame(command)),
    };
    this.socketSession = { id: this.sessionId, label: sessionLabel, socket };
  }

  static connect(host, port, head) {
    const service = new AcquisitionService(head);
    const socket = connect({ host, port });
    service.attachSocket(socket);
    service.socketConnection = socket;
    return service;
  }

  // 设备/触发器事件入口（无论本地还是网络都汇聚到这里）。
  ingest(frame) {
    const record = frame.record ?? frame;
    switch (record.kind) {
      case 'edge':
        this.onEdge(record);
        break;
      case 'hold':
        this.onHoldConfirmed(record);
        break;
      case 'hold-duplicate':
        this.onHoldDuplicate(record);
        break;
      case 'hold-rejected':
        this.onHoldRejected(record);
        break;
      case 'read':
        this.onRead(record);
        break;
      case 'read-rejected':
        this.onReadRejected(record);
        break;
      case 'release':
        this.onRelease(record);
        break;
      case 'overwritten':
        this.onOverwritten(record);
        break;
      case 'temperature':
        this.onTemperature(record);
        break;
      default:
        this.other = this.other ?? [];
        this.other.push(record);
    }
  }

  onEdge(record) {
    if (this.eventsById.has(record.id)) {
      const existing = this.eventsById.get(record.id);
      existing.duplicateTicks.push(record.tick);
      return; // 重复触发：不再次申请锁存，不耗配额。
    }
    const window = [record.tick - this.head.pre, record.tick + this.head.post];
    const event = {
      id: record.id,
      triggerTick: record.tick,
      window,
      session: this.socketSession?.id ?? 0,
      duplicateTicks: [],
      lanes: {
        hi: { holds: [], reads: [], deadline: record.tick + this.head.readDue, deadlineStatus: 'pending' },
        lo: { holds: [], reads: [], deadline: record.tick + this.head.readDue, deadlineStatus: 'pending' },
      },
      status: 'triggered',
      notes: [],
    };
    this.eventsById.set(record.id, event);
    this.order.push(record.id);
    this.requestWindowHolds(event);
  }

  // 两路分别申请；设备允许为尚未写入的槽预留位置，所以即使区间跨越当前 tick 也合法。
  requestWindowHolds(event) {
    for (const lane of ['hi', 'lo']) {
      const command = {
        cmd: 'hold',
        lane,
        range: event.window,
        requestTick: event.triggerTick,
        dedupKey: event.id,
      };
      event.lanes[lane].request = command;
      this.transport.send(command);
    }
  }

  onHoldConfirmed(record) {
    const event = this.eventForWindow(record.range, record.requestTick);
    const node = {
      holdId: record.id,
      lane: record.lane,
      range: record.range,
      requestTick: record.requestTick,
      confirmTick: record.tick,
      dedupKey: record.dedupKey,
      reads: [],
      state: 'confirmed',
      eventId: event?.id ?? null,
    };
    this.holdIndex.set(record.id, node);
    if (event) event.lanes[record.lane].holds.push(node);
  }

  onHoldDuplicate(record) {
    const event = this.eventForWindow(record.range, record.requestTick);
    if (event) {
      event.notes.push({
        code: 'duplicate-trigger-reused-latch',
        lane: record.lane,
        reusedHold: record.reused,
      });
    }
  }

  onHoldRejected(record) {
    const event = this.eventForWindow(record.range, record.requestTick);
    if (event) {
      event.lanes[record.lane].rejection = {
        reason: record.reason,
        needed: record.needed,
        available: record.available,
      };
      event.notes.push({ code: 'hold-quota-exhausted', lane: record.lane, detail: record.available });
      // 不抛异常、不阻断：后续触发仍会正常申请。
    }
  }

  onRead(record) {
    const node = this.holdIndex.get(record.holdId);
    const read = {
      atTick: record.tick,
      lane: record.lane,
      range: record.range,
      points: record.points,
      lost: record.lost,
    };
    if (node) {
      node.reads.push(read);
      const event = node.eventId ? this.eventsById.get(node.eventId) : null;
      if (event) event.lanes[record.lane].reads.push(read);
    }
  }

  onReadRejected(record) {
    const event = this.eventForWindow(record.range, null);
    if (event) {
      event.notes.push({ code: 'read-rejected', lane: record.lane, reason: record.reason });
    }
  }

  onRelease(record) {
    const node = this.holdIndex.get(record.id);
    if (node) node.state = 'released';
  }

  onOverwritten(record) {
    this.overwrites = this.overwrites ?? [];
    this.overwrites.push(record);
  }

  onTemperature(record) {
    this.temperatureLog = this.temperatureLog ?? [];
    this.temperatureLog.push(record);
  }

  // 由外部时钟每个 tick 调用：检查回读截止，到期未读即标记错过。
  tick(now) {
    for (const id of this.order) {
      const event = this.eventsById.get(id);
      for (const lane of ['hi', 'lo']) {
        const laneState = event.lanes[lane];
        if (laneState.deadlineStatus !== 'pending') continue;
        if (now > laneState.deadline) {
          const hasRead = laneState.reads.length > 0;
          laneState.deadlineStatus = hasRead ? 'met' : 'missed';
          if (!hasRead) {
            this.missedDeadlines.push({
              eventId: id,
              lane,
              due: laneState.deadline,
              atTick: now,
            });
            event.notes.push({ code: 'readback-deadline-missed', lane, due: laneState.deadline });
          } else {
            laneState.deadlineStatus = 'met';
          }
        } else if (laneState.reads.length > 0) {
          laneState.deadlineStatus = 'met';
        }
      }
    }
  }

  // 仿真/会话结束时结算：仍 pending 的时限按有无回读定 met/missed。
  settleDeadlines(now) {
    for (const id of this.order) {
      const event = this.eventsById.get(id);
      for (const lane of ['hi', 'lo']) {
        const laneState = event.lanes[lane];
        if (laneState.deadlineStatus !== 'pending') continue;
        if (laneState.reads.length > 0) {
          laneState.deadlineStatus = 'met';
        } else {
          laneState.deadlineStatus = 'missed';
          this.missedDeadlines.push({ eventId: id, lane, due: laneState.deadline, atTick: now });
          event.notes.push({ code: 'readback-deadline-missed', lane, due: laneState.deadline });
        }
      }
    }
  }

  // 主动回读某事件某路窗口（在截止前调用）。
  requestRead(eventId, lane) {
    const event = this.eventsById.get(eventId);
    if (!event) return;
    const hold = event.lanes[lane].holds.find((node) => node.state !== 'released');
    if (!hold) {
      event.notes.push({ code: 'read-skipped-no-latch', lane });
      return;
    }
    this.transport.send({ cmd: 'read', lane, range: hold.range });
  }

  releaseEvent(eventId) {
    const event = this.eventsById.get(eventId);
    if (!event) return;
    for (const lane of ['hi', 'lo']) {
      for (const hold of event.lanes[lane].holds) {
        if (hold.state !== 'released') {
          this.transport.send({ cmd: 'release', id: hold.holdId });
        }
      }
    }
  }

  eventForWindow(range, requestTick) {
    for (const id of this.order) {
      const event = this.eventsById.get(id);
      const near = requestTick === null || Math.abs(requestTick - event.triggerTick) <= 2;
      if (near && event.window[0] === range[0] && event.window[1] === range[1]) return event;
    }
    return null;
  }

  snapshot() {
    return {
      events: this.order.map((id) => this.eventsById.get(id)),
      holds: [...this.holdIndex.values()].map(({ eventId, ...rest }) => ({ ...rest, eventId })),
      missedDeadlines: this.missedDeadlines,
      overwrites: this.overwrites ?? [],
      temperatureLog: this.temperatureLog ?? [],
      session: this.socketSession?.id ?? 0,
    };
  }
}
