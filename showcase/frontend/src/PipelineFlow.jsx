import React, { useMemo } from "react";
import ReactFlow, { Background, Controls, Handle, Position } from "reactflow";
import "reactflow/dist/style.css";

/* The six pipeline stages + their HDFS output path (the real hdfs_io contract). */
export const STAGES = [
  { id: "extract", label: "Extract cohort", io: "raw/*.csv", accent: "ink" },
  { id: "stage1", label: "SOFA scoring", io: "/sofa", accent: "green" },
  { id: "stage2", label: "Propensity + IPTW", io: "/propensity", accent: "ink" },
  { id: "stage3", label: "Counterfactual", io: "/cf_outcomes", accent: "amber" },
  { id: "stage4", label: "Federated SARSA(λ)", io: "/policy/global_Q.pkl", accent: "cyan" },
  { id: "stage5", label: "Evaluation", io: "/results/*.csv", accent: "ink" },
];

/* Custom node — a little instrument tile that reflects its stage state. */
function StageNode({ data }) {
  const { index, label, io, accent, state } = data;
  return (
    <div className={`flow-node accent-${accent} state-${state}`}>
      <Handle type="target" position={Position.Left} />
      <div className="fn-top">
        <span className="fn-idx">{String(index).padStart(2, "0")}</span>
        <span className={`fn-dot state-${state}`} />
      </div>
      <div className="fn-label">{label}</div>
      <div className="fn-io">{io}</div>
      <div className="fn-status">
        {state === "running" && "running…"}
        {state === "done" && "done ✓"}
        {state === "error" && "failed ✕"}
        {state === "idle" && "idle"}
      </div>
      <Handle type="source" position={Position.Right} />
    </div>
  );
}

const nodeTypes = { stage: StageNode };

/**
 * @param {Object.<string,string>} stageStates  id -> idle|running|done|error
 */
export default function PipelineFlow({ stageStates }) {
  const nodes = useMemo(
    () =>
      STAGES.map((s, i) => ({
        id: s.id,
        type: "stage",
        position: { x: i * 210, y: (i % 2) * 34 }, // gentle zigzag so edges read
        data: {
          index: i,
          label: s.label,
          io: s.io,
          accent: s.accent,
          state: stageStates[s.id] || "idle",
        },
        draggable: false,
        connectable: false,
      })),
    [stageStates]
  );

  const edges = useMemo(
    () =>
      STAGES.slice(0, -1).map((s, i) => {
        const next = STAGES[i + 1];
        const active =
          stageStates[s.id] === "done" &&
          (stageStates[next.id] === "running" || stageStates[next.id] === "done");
        return {
          id: `${s.id}-${next.id}`,
          source: s.id,
          target: next.id,
          animated: active,
          style: {
            stroke: active ? "#7ee787" : "#223047",
            strokeWidth: active ? 2 : 1.5,
          },
        };
      }),
    [stageStates]
  );

  return (
    <div className="flow-wrap">
      <ReactFlow
        nodes={nodes}
        edges={edges}
        nodeTypes={nodeTypes}
        fitView
        fitViewOptions={{ padding: 0.18 }}
        proOptions={{ hideAttribution: true }}
        nodesDraggable={false}
        nodesConnectable={false}
        elementsSelectable={false}
        panOnDrag
        zoomOnScroll={false}
      >
        <Background color="#1e2836" gap={22} size={1} />
        <Controls showInteractive={false} />
      </ReactFlow>
    </div>
  );
}
