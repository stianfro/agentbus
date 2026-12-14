// Drop-in OpenCode plugin for agentbus.
// Copy to ~/.config/opencode/plugins/agentbus.ts (or .opencode/plugins/agentbus.ts).
//
// Registers the OpenCode session with the local agentbus daemon and drains
// unread messages into the active session when a turn finishes.

import { execFile } from "node:child_process";
import { promisify } from "node:util";

const execFileAsync = promisify(execFile);

async function runAgentbus(args: string[]): Promise<string | null> {
  try {
    const { stdout } = await execFileAsync("agentbus", args, { timeout: 2000 });
    return stdout.trim();
  } catch {
    // Fail open if agentbus daemon is not running.
    return null;
  }
}

export const AgentbusPlugin = async ({ client, directory }: any) => {
  const agentID =
    process.env.AGENTBUS_ID || process.env.REX_BLOCK || `opencode-${process.pid}`;

  await runAgentbus([
    "register",
    "--id",
    agentID,
    "--harness",
    "opencode",
    "--cwd",
    directory || process.cwd(),
  ]);

  return {
    event: async ({ event }: any) => {
      if (
        event?.type === "session.execution.succeeded" ||
        event?.type === "session.idle"
      ) {
        const sessionID = event?.properties?.sessionID;
        if (!sessionID) return;

        const raw = await runAgentbus(["read", "--agent", agentID, "--json"]);
        if (!raw) return;

        let parsed: { messages?: Array<{ id: string; from_name: string; body: string }> };
        try {
          parsed = JSON.parse(raw);
        } catch {
          return;
        }
        if (!parsed.messages || parsed.messages.length === 0) return;

        const formatted = parsed.messages
          .map((m) => `[${m.id} from ${m.from_name}]\n${m.body}`)
          .join("\n\n");

        await client.session.prompt({
          path: { id: sessionID },
          body: {
            noReply: false,
            parts: [
              {
                type: "text",
                text: `<agentbus_messages>\n${formatted}\n</agentbus_messages>`,
              },
            ],
          },
        });
      }
    },
  };
};
