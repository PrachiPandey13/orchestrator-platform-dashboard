import { useMemo } from "react";
import ReactFlow, {
  Background,
  Controls,
  Handle,
  MiniMap,
  Position,
  type Edge,
  type Node,
  type NodeProps,
} from "reactflow";
import "reactflow/dist/style.css";
import type { DagDefinition, DagTask } from "../api/types";

function TaskNode({ data }: NodeProps<{ label: string; status: string }>) {
  const st = data.status;
  const color = statusColor[st] ?? "#94a3b8";
  return (
    <div
      className="min-w-[100px] rounded-md border-2 bg-slate-950 px-2 py-1 text-xs text-slate-100 shadow"
      style={{ borderColor: color }}
    >
      <Handle type="target" position={Position.Left} className="!bg-slate-500" />
      <div className="font-medium">{data.label}</div>
      <div className="text-[10px] uppercase tracking-wide opacity-80">{st}</div>
      <Handle type="source" position={Position.Right} className="!bg-slate-500" />
    </div>
  );
}

const nodeTypes = { task: TaskNode };

function taskLevels(tasks: DagTask[]): Map<string, number> {
  const byId = new Map(tasks.map((t) => [t.taskId, t]));
  const level = new Map<string, number>();

  const visit = (id: string): number => {
    if (level.has(id)) return level.get(id)!;
    const t = byId.get(id);
    if (!t) {
      level.set(id, 0);
      return 0;
    }
    const deps = t.dependsOn?.length ? t.dependsOn : [];
    if (deps.length === 0) {
      level.set(id, 0);
      return 0;
    }
    const m = Math.max(...deps.map((d) => visit(d))) + 1;
    level.set(id, m);
    return m;
  };

  for (const t of tasks) visit(t.taskId);
  return level;
}

type Props = {
  dag: DagDefinition | null | undefined;
  taskStatuses: Record<string, string>;
};

const statusColor: Record<string, string> = {
  QUEUED: "#64748b",
  RUNNING: "#38bdf8",
  COMPLETED: "#4ade80",
  FAILED: "#f87171",
  SKIPPED: "#94a3b8",
};

export function DagViewer({ dag, taskStatuses }: Props) {
  const { nodes, edges } = useMemo(() => {
    const tasks = dag?.tasks ?? [];
    const levels = taskLevels(tasks);
    const byLevel = new Map<number, DagTask[]>();
    for (const t of tasks) {
      const lv = levels.get(t.taskId) ?? 0;
      const arr = byLevel.get(lv) ?? [];
      arr.push(t);
      byLevel.set(lv, arr);
    }
    const nodesOut: Node[] = [];
    const edgesOut: Edge[] = [];
    for (const [lv, arr] of [...byLevel.entries()].sort((a, b) => a[0] - b[0])) {
      arr.forEach((t, i) => {
        const st = taskStatuses[t.taskId] ?? "QUEUED";
        nodesOut.push({
          id: t.taskId,
          type: "task",
          position: { x: lv * 220, y: i * 100 },
          data: {
            label: `${t.taskId}${t.type ? ` · ${t.type}` : ""}`,
            status: st,
          },
        });
        for (const d of t.dependsOn ?? []) {
          edgesOut.push({
            id: `${d}-${t.taskId}`,
            source: d,
            target: t.taskId,
            animated: st === "RUNNING" || st === "QUEUED",
          });
        }
      });
    }
    return { nodes: nodesOut, edges: edgesOut };
  }, [dag, taskStatuses]);

  if (nodes.length === 0) {
    return <p className="text-slate-500 text-sm">No DAG tasks to display.</p>;
  }

  return (
    <div className="h-[360px] w-full rounded-lg border border-slate-800 bg-slate-900/50">
      <ReactFlow
        nodes={nodes}
        edges={edges}
        nodeTypes={nodeTypes}
        fitView
        proOptions={{ hideAttribution: true }}
        nodesDraggable={false}
        nodesConnectable={false}
        elementsSelectable={false}
      >
        <MiniMap />
        <Controls />
        <Background gap={16} color="#334155" />
      </ReactFlow>
    </div>
  );
}
