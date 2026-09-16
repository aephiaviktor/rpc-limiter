#!/usr/bin/env node
import { RpcLimiterPaths } from './paths';
export interface CliDependencies {
    paths?: RpcLimiterPaths;
    stdout?: (text: string) => void;
    stderr?: (text: string) => void;
    now?: () => number;
    sqliteVersion?: string;
}
export declare function runCli(argv: string[], dependencies?: CliDependencies): number;
//# sourceMappingURL=cli.d.ts.map