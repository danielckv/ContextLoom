import { spawn } from "node:child_process";
import { homedir } from "node:os";
import { delimiter, join } from "node:path";
import type { ExtensionAPI, ExtensionContext } from "@oh-my-pi/pi-coding-agent";

type HookReply = {
	decision?: "allow" | "deny";
	reason?: string;
	notice?: string;
};

async function runHook(
	eventName: string,
	payload: unknown,
	cwd: string,
): Promise<HookReply> {
	return await new Promise<HookReply>((resolve) => {
		let settled = false;
		const done = (reply: HookReply) => {
			if (!settled) {
				settled = true;
				resolve(reply);
			}
		};

		const bin = process.env.CONTEXTLOOM_BIN || "contextloom";
		const localBin = join(homedir(), ".local", "bin");
		const existingPath = process.env.PATH || "";
		const env = existingPath.split(delimiter).includes(localBin)
			? process.env
			: {
					...process.env,
					PATH: existingPath ? `${existingPath}${delimiter}${localBin}` : localBin,
				};

		let child: ReturnType<typeof spawn>;
		try {
			child = spawn(bin, ["hook", "omp", eventName], {
				cwd,
				env,
				stdio: ["pipe", "pipe", "pipe"],
			});
		} catch {
			done({});
			return;
		}

		const timer = setTimeout(() => {
			try {
				child.kill("SIGKILL");
			} catch {}
			done({});
		}, 5000);

		const chunks: Buffer[] = [];
		child.stdout?.on("data", (chunk: Buffer) => chunks.push(chunk));
		child.stdin?.on("error", () => {});
		child.on("error", () => {
			clearTimeout(timer);
			done({});
		});
		child.on("close", (code) => {
			clearTimeout(timer);
			if (code !== 0) {
				done({});
				return;
			}
			try {
				const text = Buffer.concat(chunks).toString("utf8").trim();
				done(text ? (JSON.parse(text) as HookReply) : {});
			} catch {
				done({});
			}
		});

		try {
			child.stdin?.end(JSON.stringify(payload));
		} catch {}
	});
}

export default function contextloom(pi: ExtensionAPI) {
	pi.on("before_agent_start", async (event, ctx) => {
		try {
			if (event.reason === "revive") return;
			const sessionId = ctx.sessionManager.getSessionId();
			const reply = await runHook(
				"before_agent_start",
				{ event, sessionId, cwd: ctx.cwd },
				ctx.cwd,
			);
			if (reply.notice) {
				return {
					message: {
						customType: "contextloom",
						content: reply.notice,
						display: false,
						attribution: "agent",
					},
				};
			}
		} catch {}
	});

	pi.on("tool_call", async (event, ctx) => {
		try {
			const sessionId = ctx.sessionManager.getSessionId();
			const reply = await runHook(
				"tool_call",
				{ event, sessionId, cwd: ctx.cwd },
				ctx.cwd,
			);
			if (reply.decision === "deny") {
				return { block: true, reason: reply.reason };
			}
			if (reply.notice) {
				return { additionalContext: reply.notice };
			}
		} catch {}
	});

	pi.on("tool_result", async (event, ctx) => {
		try {
			if (event.isError || !["read", "write", "edit"].includes(event.toolName)) {
				return;
			}
			const sessionId = ctx.sessionManager.getSessionId();
			await runHook(
				"tool_result",
				{ event, sessionId, cwd: ctx.cwd },
				ctx.cwd,
			);
		} catch {}
	});
}
