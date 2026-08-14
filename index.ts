import { WireShadeAgent } from './lib/agent'
import { WireShadeClient, ConnectionStateValue } from './lib/client'
import { WireShadeServer } from './lib/server'
import { parseWireGuardConfig, readWireGuardConfig } from './lib/config_parser'
import { generateKeyPair } from './lib/crypto_utils'
import { NativeWireShadeClass } from './lib/native'

const NativeWireShade = NativeWireShadeClass

export {
    WireShadeClient as WireShade,
    NativeWireShade,
    WireShadeClient,
    WireShadeAgent,
    WireShadeServer,
    ConnectionStateValue as ConnectionState,
    parseWireGuardConfig as parseConfig,
    readWireGuardConfig as readConfig,
    generateKeyPair,
}

export type {
    ClientConfig,
    WireGuardConfig,
    ReconnectConfig,
    KeyPair,
    NativeConnection,
    WireShadeDuplex,
} from './lib/types'

export type ConnectionState = typeof ConnectionStateValue[keyof typeof ConnectionStateValue]