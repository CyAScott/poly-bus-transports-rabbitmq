export enum MessageType {
  Event = 0,
  Command = 1
}

export const Headers = {
  MessageType: "MessageType"
} as const;

export class MessageInfo {
  constructor(
    public readonly type: MessageType,
    public readonly endpoint: string,
    public readonly name: string,
    public readonly major: number,
    public readonly minor: number,
    public readonly patch: number
  ) {}

  static getAttributeFromHeader(_header: string): MessageInfo | null {
    return null;
  }
}

export class IncomingMessage {
  headers = new Map<string, string>();

  constructor(
    _bus: IPolyBus,
    _body: string,
    _messageInfo: MessageInfo
  ) {}
}

export interface OutgoingMessage {
  messageInfo: MessageInfo;
  headers: Map<string, string>;
  endpoint?: string;
  body: string;
  deliverAt?: Date;
}

export interface Transaction {
  outgoingMessages: OutgoingMessage[];
}

export interface IncomingTransaction {
  commit(): Promise<void>;
}

export interface OutgoingTransaction extends Transaction {}

export interface IPolyBus {
  name: string;
  properties: Map<string, object>;
  transport: unknown;
  incomingPipeline: unknown[];
  outgoingPipeline: unknown[];
  messages: {
    getHeaderByMessageInfo(messageInfo: MessageInfo): string;
    getTypeByMessageInfo(messageInfo: MessageInfo): new () => unknown;
    getMessageInfo(type: new () => unknown): MessageInfo;
    add(type: new () => unknown): MessageInfo;
  };
  createIncomingTransaction(message: IncomingMessage): Promise<IncomingTransaction>;
  createOutgoingTransaction(): Promise<OutgoingTransaction>;
  send(transaction: Transaction): Promise<void>;
  start(): Promise<void>;
  stop(): Promise<void>;
}

export interface ITransport {
  start(): Promise<void>;
  stop(): Promise<void>;
  subscribe(messageInfo: MessageInfo): Promise<void>;
  handle(transaction: Transaction): Promise<void>;
}
