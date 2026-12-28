// One log format for every process: [TAG] time message
export function log(tag: string, text: string) {
  console.log(`[${tag}] ${new Date().toISOString().slice(11, 19)} ${text}`);
}

export const errorText = (error: unknown) => (error instanceof Error ? error.message : String(error));

export const sleep = (ms: number) => new Promise<void>((resolve) => setTimeout(resolve, ms));
