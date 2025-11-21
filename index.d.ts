import type EventEmitter from 'node:events';

export type WebrtcUnreliableServerEvents = {
    message: [remoteAddress: string, message: Buffer];
    error: [error: Error];
    close: [];
};

export type RTCHandshake = {
    answer: RTCSessionDescriptionInit;
    candidate: RTCLocalIceCandidateInit;
}

export declare class WebrtcUnreliableServer extends EventEmitter<WebrtcUnreliableServerEvents> {
    accept(sdpDescriptor: string | Buffer, parse?: true): Promise<RTCHandshake>;
    accept(sdpDescriptor: string | Buffer, parse: false): Promise<string>;

    kick(remoteAddress: string): void;
    send(remoteAddress: string, message: Buffer): void;

    close(): Promise<void>;
}
