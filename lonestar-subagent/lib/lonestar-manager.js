/**
 * LoneStar 四件套管理器（增量改造，零新增依赖）。
 *
 * 1. 过程号 PROC-YYYYMMDD-NN：spawn 时分配，计数器存 proc-counter.json。
 * 2. 原文归档：子代理完成后把子会话完整记录归档到 <archiveRoot>\<PROC>\transcript.jsonl。
 * 3. 结果契约：完成回报追加 {proc, status, summary(≤200), artifacts[]}。
 * 4. 可见性过滤：list_agents 对 depth≥2 默认只显示过程号+状态+摘要。
 *
 * 全部本地 JSONL / 文件操作，仅用 node:fs / node:path / node:zlib（Node 24 内置 zstd）。
 * @module @local/lonestar-subagent/lonestar-manager
 */
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import zlib from "node:zlib";
import { fileURLToPath } from "node:url";

/** zstd 帧魔数（小端 uint32），与 dsh-session-persistence-jsonl 一致。 */
const ZSTD_MAGIC = 4247762216;

/** 当前模块所在目录（lib/）。 */
const HERE = path.dirname(fileURLToPath(import.meta.url));
/** 插件根目录（lonestar-subagent/）。 */
const PLUGIN_ROOT = path.dirname(HERE);

/**
 * 复刻原生 scanZstdFrames：不解压、仅按帧结构定位完整帧区间。
 * 拼接帧容器：首帧=会话头，后续帧=JSONL 批量事件。
 * @param {Buffer} buffer - 完整字节。
 * @returns {{frames: Array<{start:number,end:number}>, tornStart?: number}}
 */
function scanZstdFrames(buffer) {
	const frames = [];
	let offset = 0;
	while (offset < buffer.length) {
		const start = offset;
		if (buffer.length - offset < 4) return { frames, tornStart: start };
		if (buffer.readUInt32LE(offset) !== ZSTD_MAGIC) throw new Error(`invalid zstd frame magic at byte ${offset}`);
		offset += 4;
		if (offset === buffer.length) return { frames, tornStart: start };
		const descriptor = buffer.readUInt8(offset);
		offset += 1;
		if ((descriptor & 24) !== 0) throw new Error(`reserved frame-header bit at byte ${offset - 1}`);
		const contentSizeFlag = descriptor >>> 6;
		const singleSegment = (descriptor & 32) !== 0;
		const checksum = (descriptor & 4) !== 0;
		const dictionaryFlag = descriptor & 3;
		const dictionaryBytes = dictionaryFlag === 3 ? 4 : dictionaryFlag;
		const contentSizeBytes = contentSizeFlag === 0 ? (singleSegment ? 1 : 0) : 1 << contentSizeFlag;
		const remainingHeaderBytes = (singleSegment ? 0 : 1) + dictionaryBytes + contentSizeBytes;
		if (buffer.length - offset < remainingHeaderBytes) return { frames, tornStart: start };
		offset += remainingHeaderBytes;
		for (;;) {
			if (buffer.length - offset < 3) return { frames, tornStart: start };
			const blockHeader = buffer.readUIntLE(offset, 3);
			offset += 3;
			const lastBlock = (blockHeader & 1) !== 0;
			const blockType = (blockHeader >>> 1) & 3;
			const blockSize = blockHeader >>> 3;
			if (blockType === 3) throw new Error(`reserved block type at byte ${offset - 3}`);
			const payloadBytes = blockType === 1 ? 1 : blockSize;
			if (buffer.length - offset < payloadBytes) return { frames, tornStart: start };
			offset += payloadBytes;
			if (lastBlock) break;
		}
		if (checksum) {
			if (buffer.length - offset < 4) return { frames, tornStart: start };
			offset += 4;
		}
		frames.push({ start, end: offset });
	}
	return { frames };
}

/**
 * 把拼接帧 zstd 会话文件解成完整 JSONL 文本。
 * 只解完整帧；末尾撕裂帧尽力恢复（失败则忽略并标注）。
 * @param {Buffer} buffer - session.v4.jsonl.zstd 原始字节。
 * @returns {{text: string, completeFrames: number, torn: boolean}}
 */
function decompressSession(buffer) {
	const { frames, tornStart } = scanZstdFrames(buffer);
	const parts = [];
	let completeFrames = 0;
	for (const frame of frames) {
		try {
			parts.push(zlib.zstdDecompressSync(buffer.subarray(frame.start, frame.end)));
			completeFrames += 1;
		} catch {
			// 单帧损坏：跳过，保留其余帧。
		}
	}
	let torn = false;
	if (tornStart !== void 0 && tornStart < buffer.length) {
		torn = true;
		try {
			parts.push(zlib.zstdDecompressSync(buffer.subarray(tornStart), { finishFlush: zlib.constants.ZSTD_e_flush }));
		} catch {
			// 撕裂帧无法恢复：忽略。
		}
	}
	return { text: Buffer.concat(parts).toString("utf8"), completeFrames, torn };
}

/** 截断摘要到 ≤200 字。 */
function summarize(text, limit = 200) {
	const clean = String(text ?? "").replace(/\s+/g, " ").trim();
	return clean.length <= limit ? clean : clean.slice(0, limit - 1) + "…";
}

/** 从内容块数组提取纯文本。 */
function textOf(blocks) {
	if (!Array.isArray(blocks)) return "";
	return blocks.filter((b) => b && b.type === "text" && typeof b.text === "string").map((b) => b.text).join("\n");
}

/** 尽力从文本中提取类文件路径作为 artifacts（贪婪，排除空白/引号/CJK）。 */
function extractArtifacts(text) {
	const found = /* @__PURE__ */ new Set();
	const re = /(?:[A-Za-z]:[\\/]|\/)[^\s'"<>|,;:()\u4e00-\u9fff]+/g;
	let m;
	while ((m = re.exec(text)) !== null && found.size < 20) {
		const p = m[0].replace(/[.,;:)\]]+$/, "");
		if (p.length > 1) found.add(p);
	}
	return [...found];
}

/** 本地日期 YYYYMMDD（Asia/Shanghai 由主机时区决定，这里用本地时区）。 */
function dateStamp(now = new Date()) {
	const y = now.getFullYear();
	const m = String(now.getMonth() + 1).padStart(2, "0");
	const d = String(now.getDate()).padStart(2, "0");
	return `${y}${m}${d}`;
}

/**
 * 创建 LoneStar 管理器。
 * @param {object} config - { archiveRoot, sessionsRoot, visibility, proc, archive, stateDir }。
 * @returns 管理器 API。
 */
export function createLonestarManager(config) {
	const archiveRoot = config.archiveRoot ?? path.join(PLUGIN_ROOT, "lonestar-archive");
	const sessionsRoot = config.sessionsRoot ?? path.join(os.homedir(), ".dsh", "sessions");
	const visibility = config.visibility ?? "proc";
	const procEnabled = config.proc !== false;
	const archiveEnabled = config.archive !== false;
	const stateDir = config.stateDir ?? PLUGIN_ROOT;
	const counterPath = path.join(stateDir, "proc-counter.json");
	const registryPath = path.join(stateDir, "proc-registry.jsonl");

	/** 已处理的 settlement 消息 id，避免重复追加契约块。 */
	const seenMessages = /* @__PURE__ */ new Set();
	/** childSessionId -> proc 的内存索引（registry 的轻量缓存）。 */
	const procByChild = /* @__PURE__ */ new Map();

	function ensureStateDir() {
		fs.mkdirSync(stateDir, { recursive: true });
	}

	function readRegistry() {
		if (!fs.existsSync(registryPath)) return [];
		const lines = fs.readFileSync(registryPath, "utf8").split(/\r?\n/).filter((l) => l.trim().length > 0);
		const out = [];
		for (const line of lines) {
			try {
				out.push(JSON.parse(line));
			} catch {
				// 跳过损坏行。
			}
		}
		return out;
	}

	function writeRegistry(rows) {
		ensureStateDir();
		const tmp = registryPath + ".tmp";
		fs.writeFileSync(tmp, rows.map((r) => JSON.stringify(r)).join("\n") + "\n", "utf8");
		fs.renameSync(tmp, registryPath);
	}

	function nextProc() {
		const today = dateStamp();
		let counter = { date: today, count: 0 };
		try {
			const raw = JSON.parse(fs.readFileSync(counterPath, "utf8"));
			if (raw && raw.date === today && Number.isSafeInteger(raw.count)) counter = { date: today, count: raw.count };
		} catch {
			// 计数器缺失/损坏：从 0 开始。
		}
		counter.count += 1;
		fs.mkdirSync(stateDir, { recursive: true });
		fs.writeFileSync(counterPath, JSON.stringify(counter), "utf8");
		return `PROC-${today}-${String(counter.count).padStart(2, "0")}`;
	}

	/** 在 sessions 树下按 sessionId 定位会话目录（递归，限深）。 */
	function findSessionDir(sessionId, root = sessionsRoot, depth = 0) {
		if (depth > 4) return void 0;
		let entries;
		try {
			entries = fs.readdirSync(root, { withFileTypes: true });
		} catch {
			return void 0;
		}
		for (const e of entries) {
			if (!e.isDirectory()) continue;
			const full = path.join(root, e.name);
			if (e.name === sessionId) return full;
		}
		for (const e of entries) {
			if (!e.isDirectory()) continue;
			const hit = findSessionDir(sessionId, path.join(root, e.name), depth + 1);
			if (hit) return hit;
		}
		return void 0;
	}

	/** 定位并解压子会话 transcript；返回 {text, sourcePath, completeFrames, torn} 或 null。 */
	function loadTranscript(sessionId) {
		const dir = findSessionDir(sessionId);
		if (!dir) return null;
		for (const name of ["session.v4.jsonl.zstd", "session.v4.jsonl", "session.jsonl.zstd", "session.jsonl"]) {
			const file = path.join(dir, name);
			if (!fs.existsSync(file)) continue;
			const raw = fs.readFileSync(file);
			if (name.endsWith(".zstd")) {
				try {
					const { text, completeFrames, torn } = decompressSession(raw);
					return { text, sourcePath: file, completeFrames, torn };
				} catch {
					continue;
				}
			}
			return { text: raw.toString("utf8"), sourcePath: file, completeFrames: -1, torn: false };
		}
		return null;
	}

	return {
		/** 只读：childSessionId -> 当前 registry 行。 */
		procOf(childSessionId) {
			if (procByChild.has(childSessionId)) return procByChild.get(childSessionId);
			const row = readRegistry().find((r) => r.childSessionId === childSessionId);
			if (row) procByChild.set(childSessionId, row);
			return row;
		},

		/**
		 * ① 过程号：spawn 时分配并登记。
		 * @param {{childSessionId:string, childName?:string, parentSessionId?:string, depth?:number, provider?:string, label?:string}} info
		 * @returns {proc:string, row:object} 或 procEnabled=false 时 {proc:null}
		 */
		assignProc(info) {
			if (!procEnabled || !info?.childSessionId) return { proc: null };
			const proc = nextProc();
			const row = {
				proc,
				childSessionId: info.childSessionId,
				name: info.childName ?? info.childSessionId,
				depth: Number.isSafeInteger(info.depth) ? info.depth : 1,
				createdAt: new Date().toISOString(),
				status: "running",
				provider: info.provider,
				label: info.label
			};
			const rows = readRegistry();
			rows.push(row);
			writeRegistry(rows);
			procByChild.set(info.childSessionId, row);
			return { proc, row };
		},

		/**
		 * ② + ③ 完成：归档原文 + 生成契约 + 更新 registry。
		 * @param {object} info - subagent/end 的 SubagentRunEndInfo。
		 * @returns {{proc:string|null, archived:boolean, archivePath:string|null, contract:object|null}}
		 */
		onChildEnd(info) {
			const childSessionId = info?.id;
			const existing = childSessionId ? this.procOf(childSessionId) : void 0;
			const proc = existing?.proc ?? null;
			const stopReason = info?.stopReason ?? "unknown";
			const closingText = textOf(info?.lastAssistantMessage);
			const summary = summarize(closingText);
			const artifacts = extractArtifacts(closingText);
			const contract = { proc, status: stopReason, summary, artifacts };

			let archived = false;
			let archivePath = null;
			let archiveNote = null;
			if (proc && archiveEnabled) {
				try {
					const dir = path.join(archiveRoot, proc);
					fs.mkdirSync(dir, { recursive: true });
					archivePath = path.join(dir, "transcript.jsonl");
					const transcript = loadTranscript(childSessionId);
					if (transcript) {
						fs.appendFileSync(archivePath, transcript.text, "utf8");
						if (!transcript.text.endsWith("\n")) fs.appendFileSync(archivePath, "\n", "utf8");
						archived = true;
						if (transcript.torn) archiveNote = `torn-final-frame-ignored (source: ${transcript.sourcePath})`;
					} else {
						// 定位不到子会话文件：归档能拿到的全部输出并标注。
						const fallback = [
							JSON.stringify({ type: "lonestar-archive-note", reason: "session-file-not-found", childSessionId, archivedAt: new Date().toISOString() }),
							closingText.length > 0 ? closingText : "(no captured output)"
						].join("\n") + "\n";
						fs.appendFileSync(archivePath, fallback, "utf8");
						archived = true;
						archiveNote = `session-file-not-found; archived captured output only (source: lastAssistantMessage)`;
					}
				} catch (error) {
					archiveNote = `archive-failed: ${String(error)}`;
				}
			}

			// 更新 registry：status=archived + 归档路径 + 契约摘要。
			if (proc) {
				const rows = readRegistry();
				const row = rows.find((r) => r.proc === proc);
				if (row) {
					row.status = archived ? "archived" : `settled:${stopReason}`;
					row.stopReason = stopReason;
					row.summary = summary;
					row.artifacts = artifacts;
					row.endedAt = new Date().toISOString();
					if (archivePath) row.archivePath = archivePath;
					if (archiveNote) row.archiveNote = archiveNote;
					writeRegistry(rows);
					procByChild.set(childSessionId, row);
				}
			}
			return { proc, archived, archivePath, contract };
		},

		/**
		 * ③ 契约块追加到完成回报消息（agent/inbox/inserted 的 subagent-settled 消息）。
		 * 就地尽力修改 message.content；失败不抛出（契约已持久化在 registry/archive）。
		 * @param {object} payload - {agent, message}。
		 * @returns {boolean} 是否成功追加。
		 */
		appendContractToSettlement(payload) {
			const message = payload?.message;
			if (!message || typeof message !== "object") return false;
			const source = message.source;
			if (!source || source.kind !== "subagent-settled") return false;
			const childSessionId = source.senderSessionId;
			if (!childSessionId) return false;
			if (message.id && seenMessages.has(message.id)) return false;
			const row = this.procOf(childSessionId);
			if (!row) return false;
			if (message.id) seenMessages.add(message.id);
			const stopReason = source.stopReason ?? row.stopReason ?? "unknown";
			const closingText = textOf(Array.isArray(message.content) ? message.content : []);
			const summary = summarize(closingText) || row.summary || "";
			const artifacts = extractArtifacts(closingText);
			const block = {
				type: "text",
				text: `\n[LoneStar 结果契约] ${JSON.stringify({ proc: row.proc, status: stopReason, summary, artifacts })}`
			};
			try {
				if (Array.isArray(message.content)) {
					message.content.push(block);
					return true;
				}
			} catch {
				// content 只读：放弃就地追加（契约仍在 registry/archive）。
			}
			return false;
		},

		/**
		 * ④ 可见性过滤：重算 list_agents 树并按 visibility 渲染。
		 * @param {object} ctx - Cordis 上下文（读 subagents/agents）。
		 * @param {object} exec - ToolExecution（.agent/.signal）。
		 * @param {string} ROOT_AGENT_NAME - 根代理名。
		 * @returns {Promise<Array<{type:"text",text:string>}|null>} 渲染内容；null 表示不过滤。
		 */
		async filterListAgents(ctx, exec, ROOT_AGENT_NAME) {
			if (visibility !== "proc") return null;
			const parent = exec?.agent;
			if (!parent) return null;
			const root = ctx.subagents.rootOf(parent);
			const entries = await ctx.subagents.listDescendants(root.id, exec.signal);
			const statusOf = (id) => (ctx.agents.get(id)?.status === "running" ? "running" : "inactive");
			const lines = [];
			// 根：depth 0，完整显示。
			lines.push(`${ROOT_AGENT_NAME} [${statusOf(root.id)}] — root agent`);
			for (const entry of entries) {
				if (entry.kind === "diagnostic") {
					lines.push(`${entry.path ?? entry.id} [${entry.reason}]`);
					continue;
				}
				if (entry.mode !== "continuable") continue;
				const name = entry.path ?? entry.id;
				const status = statusOf(entry.id);
				const depth = Number.isSafeInteger(entry.depth) ? entry.depth : 1;
				if (depth >= 2) {
					const row = this.procOf(entry.id);
					const proc = row?.proc ?? "(untracked)";
					const summary = row?.summary ?? entry.label ?? "";
					lines.push(`${name} [${status}] — proc:${proc}${summary ? ` | ${summarize(summary, 120)}` : ""}`);
				} else {
					lines.push(`${name} [${status}]${entry.label ? ` — ${entry.label}` : ""}`);
				}
			}
			return [{ type: "text", text: lines.join("\n") }];
		},

		paths: { counterPath, registryPath, archiveRoot, sessionsRoot, stateDir }
	};
}

export { PLUGIN_ROOT, HERE };