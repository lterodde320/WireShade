import { readFileSync } from 'node:fs'
import * as path from 'node:path'
import type { NativeWireShade as NativeWireShadeType } from './types'

function isMusl(): boolean {
    if (process.platform !== 'linux') return false
    try {
        return readFileSync('/usr/bin/ldd', 'utf-8').includes('musl')
    } catch {
        const report = process.report?.getReport?.() as
            | { header?: { glibcVersionRuntime?: unknown }; sharedObjects?: unknown }
            | undefined
        if (report?.header?.glibcVersionRuntime) return false
        if (Array.isArray(report?.sharedObjects)) {
            return report.sharedObjects.some(
                (f: string) => f.includes('libc.musl-') || f.includes('ld-musl-'),
            )
        }
        return false
    }
}

function resolveBindingName(): string {
    const key = `${process.platform}-${process.arch}`
    switch (key) {
        case 'win32-x64':
            return '../../wireshade.win32-x64-msvc.node'
        case 'darwin-x64':
            return '../../wireshade.darwin-x64.node'
        case 'darwin-arm64':
            return '../../wireshade.darwin-arm64.node'
        case 'linux-x64':
            return isMusl() ? '../../wireshade.linux-x64-musl.node' : '../../wireshade.linux-x64-gnu.node'
        case 'linux-arm64':
            return isMusl() ? '../../wireshade.linux-arm64-musl.node' : '../../wireshade.linux-arm64-gnu.node'
        case 'linux-arm':
            return isMusl() ? '../../wireshade.linux-arm-musleabihf.node' : '../../wireshade.linux-arm-gnueabihf.node'
        default:
            throw new Error(`Unsupported platform: ${key}`)
    }
}

function resolveBindingBasename(): string {
    return path.basename(resolveBindingName())
}

function loadBinding(): { WireShade: new (...args: any[]) => NativeWireShadeType } {
    try {
        return require(resolveBindingName())
    } catch (primaryError: unknown) {
        const basename = resolveBindingBasename()
        const candidates: string[] = [
            path.join(path.dirname(process.execPath), basename),
        ]
        const bundleDir = process.env.TUNLS_BUNDLE_DIR
        if (bundleDir) {
            candidates.push(path.join(bundleDir, basename))
        }

        for (const candidate of candidates) {
            try {
                return require(candidate)
            } catch {
                // try next candidate
            }
        }

        const err = new Error(`Could not load native binding for ${process.platform}-${process.arch}`)
        ;(err as Error & { cause?: unknown }).cause = primaryError
        throw err
    }
}

const binding = loadBinding()

export const NativeWireShadeClass = binding.WireShade
