
import { useState, Fragment } from "react";
import {
  Database, Workflow, Cloud, Activity,
  ArrowUpRight, Menu, X, Terminal,
  Layers, ShieldCheck, Zap, ChevronRight
} from "lucide-react";
import "./App.css";

const technologies = [
  "Python", "SQL", "PySpark", "Apache Airflow",
  "AWS", "Amazon S3", "Parquet", "Docker"
];


const pipeline = [
  {
    name: "Extract",
    detail: "CSV · REST API",
    icon: Database,
    description: "Read raw transactional data from source systems and ingest it into the pipeline.",
    code: `from pyspark.sql import SparkSession

spark = SparkSession.builder \\
    .appName("DataForge") \\
    .getOrCreate()

df = spark.read.option(
    "header", True
).csv("data/orders.csv")

df.show(5)`,
    input: "CSV / API source",
    output: "Raw orders DataFrame",
    engineering: "Schema inference, source connectivity, ingestion logging and record-count tracking."
  },
  {
    name: "Transform",
    detail: "PySpark · SQL",
    icon: Workflow,
    description: "Clean the raw data, cast data types and apply business transformations.",
    code: `from pyspark.sql.functions import (
    col, trim
)

clean_df = df \\
    .withColumn(
        "customer_id",
        trim(col("customer_id"))
    ) \\
    .withColumn(
        "amount",
        col("amount").cast("double")
    ) \\
    .filter(col("amount") > 0)

clean_df.show(5)`,
    input: "Raw orders DataFrame",
    output: "Cleaned orders DataFrame",
    engineering: "Data type enforcement, invalid-record handling, null management and transformation logic.",

performance: [
  {
    title: "Narrow vs Wide Transformations",
    description: "Understand when Spark can process data within existing partitions and when it needs a shuffle.",
    narrow: "filter(), select(), withColumn()",
    wide: "groupBy(), distinct(), repartition()",
    code: `# Narrow transformation
filtered_df = df.filter(
    col("amount") > 1000
)

# Wide transformation
summary_df = df.groupBy(
    "customer_id"
).sum("amount")`,
    insight: "Wide transformations generally introduce shuffle boundaries and can create new stages. Narrow transformations can be pipelined within a stage."
  },
  {
    title: "Partitioning & Shuffle Optimization",
    description: "Control data distribution to improve parallelism and reduce unnecessary data movement.",
    narrow: "coalesce(4)",
    wide: "repartition(8)",
    code: `# Reduce partitions with minimal shuffle
df_small = df.coalesce(4)

# Redistribute data across partitions
df_balanced = df.repartition(8)

# Partition by a business key
df_keyed = df.repartition(
    8, col("customer_id")
)`,
    insight: "Use coalesce primarily to reduce partitions. Use repartition when you need redistribution. Check partition sizes and data skew rather than choosing partition counts blindly."
  },
  {
    title: "Broadcast Joins & Data Skew",
    description: "Choose appropriate join strategies to reduce shuffle overhead when joining large and small datasets.",
    narrow: "Broadcast the small lookup table",
    wide: "Shuffle-based join",
    code: `from pyspark.sql.functions import broadcast

# Small lookup table
result = large_df.join(
    broadcast(small_df),
    on="customer_id",
    how="inner"
)`,
    insight: "Broadcast joins can avoid shuffling the large side when the small relation safely fits in executor memory. For skewed joins, investigate Spark UI metrics and consider AQE or salting."
  }
],

  },
  
  {
    name: "Validate",
    detail: "Quality · Reconciliation",
    icon: ShieldCheck,
    description: "Check whether the transformed dataset meets quality and business requirements.",
    code: `from pyspark.sql.functions import (
    col, count, when
)

total_records = clean_df.count()

null_records = clean_df.filter(
    col("customer_id").isNull()
).count()

duplicate_records = (
    clean_df.count()
    - clean_df.dropDuplicates(
        ["order_id"]
    ).count()
)

print("Total:", total_records)
print("Nulls:", null_records)
print("Duplicates:", duplicate_records)`,
    input: "Cleaned orders DataFrame",
    output: "Validation metrics",
    engineering: "Completeness, uniqueness, null checks, referential integrity and source-to-target reconciliation."
  },
  {
    name: "Load",
    detail: "Amazon S3",
    icon: Cloud,
    description: "Write validated records to cloud storage for downstream consumption.",
    code: `(
    clean_df.write
    .mode("overwrite")
    .format("parquet")
    .save(
        "s3a://dataforge/orders/"
    )
)`,
    input: "Validated DataFrame",
    output: "Parquet files in S3",
    engineering: "Write modes, partition strategy, file sizing, retries and safe publishing."
  },
  {
    name: "Store",
    detail: "Parquet · Data Lake",
    icon: Layers,
    description: "Organize data in an efficient columnar storage format for analytics.",
    code: `stored_df = spark.read.parquet(
    "s3a://dataforge/orders/"
)

stored_df.printSchema()
stored_df.show(5)`,
    input: "S3 data location",
    output: "Analytics-ready dataset",
    engineering: "Column pruning, predicate pushdown, compression and partition pruning."
  },
  {
    name: "Orchestrate",
    detail: "Apache Airflow",
    icon: Activity,
    description: "Schedule and coordinate pipeline execution with dependencies and retries.",
    code: `from airflow import DAG
from airflow.operators.bash import (
    BashOperator
)
from datetime import datetime

with DAG(
    "dataforge_etl",
    start_date=datetime(2026, 1, 1),
    schedule="@daily",
    catchup=False
) as dag:

    extract = BashOperator(
        task_id="extract",
        bash_command="python extract.py"
    )

    transform = BashOperator(
        task_id="transform",
        bash_command="spark-submit transform.py"
    )

    extract >> transform`,
    input: "Pipeline tasks",
    output: "Scheduled workflow",
    engineering: "Task dependencies, scheduling, retries, logging and failure alerts."
  }
];


const sampleRows = {
  Extract: [
    { order_id: 101, customer_id: "C01", amount: 1200, status: "SUCCESS" },
    { order_id: 102, customer_id: "C02", amount: 800, status: "SUCCESS" },
    { order_id: 103, customer_id: "C01", amount: -200, status: "FAILED" },
    { order_id: 104, customer_id: "C03", amount: 2500, status: "SUCCESS" }
  ],
  Transform: [
    { order_id: 101, customer_id: "C01", amount: 1200, status: "SUCCESS" },
    { order_id: 102, customer_id: "C02", amount: 800, status: "SUCCESS" },
    { order_id: 104, customer_id: "C03", amount: 2500, status: "SUCCESS" }
  ]
};

const stageMetrics = {
  Extract: { input: 4, output: 4, rejected: 0 },
  Transform: { input: 4, output: 3, rejected: 1 },
  Validate: { input: 3, output: 3, rejected: 0 },
  Load: { input: 3, output: 3, rejected: 0 },
  Store: { input: 3, output: 3, rejected: 0 },
  Orchestrate: { input: 3, output: 3, rejected: 0 }
};


const projects = [
  {
    title: "End-to-End ETL Pipeline",
    category: "DATA ENGINEERING",
    description: "A scalable data pipeline using Python, PySpark, Airflow and Amazon S3.",
    stack: ["Python", "PySpark", "Airflow", "AWS"],
    icon: Workflow
  },
  {
    title: "SQL Performance Engineering",
    category: "DATABASE ENGINEERING",
    description: "Query optimization, indexing, window functions and execution plan analysis.",
    stack: ["SQL Server", "SQL", "Optimization"],
    icon: Database
  },
  {
    title: "Data Quality Framework",
    category: "DATA QUALITY",
    description: "Automated schema validation, duplicate detection and source-to-target reconciliation.",
    stack: ["Python", "SQL", "PySpark"],
    icon: ShieldCheck
  }
];


function SparkSimulator() {

  const [inputPartitions, setInputPartitions] = useState(4);
  const [shufflePartitions, setShufflePartitions] = useState(4);
  const [executorCount, setExecutorCount] = useState(2);
  const [coresPerExecutor, setCoresPerExecutor] = useState(2);
  const [activeStage, setActiveStage] = useState(1);
  const [allocationWave, setAllocationWave] = useState(1);
  


  const inputTasks = Array.from(
    { length: inputPartitions },
    (_, i) => i + 1
  );

  const shuffleTasks = Array.from(
    { length: shufflePartitions },
    (_, i) => i + 1
  );


const currentTaskCount =
activeStage === 1
  ? inputPartitions
  : shufflePartitions;

const totalSlots = executorCount * coresPerExecutor;

const runningTasks = Math.min(
currentTaskCount,
totalSlots
);

const waitingTasks = Math.max(
currentTaskCount - totalSlots,
0
);

const scheduledTasks = Array.from(
{ length: currentTaskCount },
(_, index) => ({
  id: index + 1,
  executor:
    Math.floor((index % totalSlots) / coresPerExecutor) + 1,
  slot: (index % coresPerExecutor) + 1,
  wave: Math.floor(index / totalSlots) + 1
})
);

const totalWaves = Math.ceil(currentTaskCount / totalSlots);

const completedTasks = Math.min(
  currentTaskCount,
  (allocationWave - 1) * totalSlots
);

const remainingTasks = currentTaskCount - completedTasks;

const activeTasks =
  allocationWave > totalWaves
    ? 0
    : Math.min(totalSlots, remainingTasks);

const demoMetrics = [
  {
    label: "AVG TASK DURATION",
    value: "420 ms",
    description: "Illustrative average"
  },
  {
    label: "SHUFFLE READ",
    value: "128 MB",
    description: "Data read after shuffle"
  },
  {
    label: "SHUFFLE WRITE",
    value: "128 MB",
    description: "Data written during shuffle"
  },
  {
    label: "MEMORY SPILL",
    value: "16 MB",
    description: "Illustrative memory spill"
  },
  {
    label: "DISK SPILL",
    value: "0 MB",
    description: "Illustrative disk spill"
  },
  {
    label: "COMPLETED TASKS",
    value: `${completedTasks}/${currentTaskCount}`,
    description: `${activeTasks} tasks currently running`
  }
];


  return (
    <div className="spark-simulator">
      <div className="simulator-header">
        <div>
          <span className="project-category">
            DISTRIBUTED EXECUTION
          </span>
          <h3>Spark Execution Simulator</h3>
          <p>
            Explore how Spark distributes tasks across partitions
            and stages.
          </p>
        </div>
        <span className="simulator-badge">INTERACTIVE</span>
      </div>

      <div className="partition-controls">
        <div>
          <label>INPUT PARTITIONS</label>
          <div className="partition-buttons">
            {[4, 8, 16].map(n => (
              <button
                key={n}
                className={inputPartitions === n ? "selected" : ""}
                onClick={() => setInputPartitions(n)}
              >
                {n}
              </button>
            ))}
          </div>
        </div>

        <div>
          <label>SHUFFLE PARTITIONS</label>
          <div className="partition-buttons">
            {[4, 8, 16].map(n => (
              <button
                key={n}
                className={shufflePartitions === n ? "selected" : ""}
                onClick={() => setShufflePartitions(n)}
              >
                {n}
              </button>
            ))}
          </div>
        </div>
      </div>

      <div className="simulator-summary">
        <div>
          <span>STAGE 1 TASKS</span>
          <strong>{inputPartitions}</strong>
        </div>
        <div>
          <span>SHUFFLE PARTITIONS</span>
          <strong>{shufflePartitions}</strong>
        </div>
        <div>
          <span>STAGE 2 TASKS</span>
          <strong>{shufflePartitions}</strong>
        </div>
        <div>
          <span>TOTAL TASKS</span>
          <strong>{inputPartitions + shufflePartitions}</strong>
        </div>
      </div>

      <div className="execution-stage">
        <div className="stage-heading">
          <div>
            <span>STAGE 01</span>
            <h4>Filter Transformation</h4>
          </div>
          <span className="narrow-label">NARROW</span>
        </div>

        <p>
          Each input partition is processed independently.
          One task is created per partition in this stage.
        </p>

        <div className="partition-grid">
          {inputTasks.map(n => (
            <div className="partition-box" key={n}>
              <span>P{n}</span>
              <small>Task {n}</small>
            </div>
          ))}
        </div>
      </div>

      <div className="shuffle-boundary">
        <span className="shuffle-line"></span>
        <div>
          <strong>SHUFFLE BOUNDARY</strong>
          <p>Data redistributed by grouping key</p>
        </div>
        <span className="shuffle-line"></span>
      </div>

      <div className="execution-stage">
        <div className="stage-heading">
          <div>
            <span>STAGE 02</span>
            <h4>GroupBy Aggregation</h4>
          </div>
          <span className="wide-label">WIDE</span>
        </div>

        <p>
          Spark reads the shuffled data. Each shuffle partition
          is processed by one task in this stage.
        </p>

        <div className="partition-grid">
          {shuffleTasks.map(n => (
            <div className="partition-box shuffle-box" key={n}>
              <span>S{n}</span>
              <small>Task {n}</small>
            </div>
          ))}
        </div>
      </div>

      
<div className="executor-section">
  <span className="project-category">
    EXECUTION LAYER
  </span>

  <h4>Dynamic Executor Scheduling</h4>

  <p>
    Configure executor resources and observe conceptual
    task allocation.
  </p>

  <div className="partition-controls">
    <div>
      <label>NUMBER OF EXECUTORS</label>
      <div className="partition-buttons">
        {[2, 3, 4].map(n => (
          <button
            key={n}
            className={executorCount === n ? "selected" : ""}
            onClick={() => setExecutorCount(n)}
          >
            {n}
          </button>
        ))}
      </div>
    </div>

    <div>
      <label>CORES PER EXECUTOR</label>
      <div className="partition-buttons">
        {[2, 4].map(n => (
          <button
            key={n}
            className={coresPerExecutor === n ? "selected" : ""}
            onClick={() => setCoresPerExecutor(n)}
          >
            {n}
          </button>
        ))}
      </div>
    </div>
  </div>

  <div className="partition-controls">
    <div>
      <label>SELECT STAGE</label>
      <div className="partition-buttons">
        {[1, 2].map(n => (
          <button
            key={n}
            className={activeStage === n ? "selected" : ""}
            onClick={() => {
              setActiveStage(n);
              setAllocationWave(1);
            }}
          >
            Stage {n}
          </button>
        ))}
      </div>
    </div>
  </div>

  <div className="simulator-summary">
    <div>
      <span>TOTAL EXECUTORS</span>
      <strong>{executorCount}</strong>
    </div>

    <div>
      <span>TOTAL CPU SLOTS</span>
      <strong>{totalSlots}</strong>
    </div>

    <div>
      <span>RUNNING TASKS</span>
      <strong>{runningTasks}</strong>
    </div>

    <div>
      <span>WAITING TASKS</span>
      <strong>{waitingTasks}</strong>
    </div>
  </div>

  <div className="allocation-section">
  <div className="allocation-heading">
    <span className="project-category">
      LIVE TASK ALLOCATION
    </span>
    <h4>Executor Task Scheduling</h4>
    <p>
      Observe how Spark assigns tasks to executor CPU slots
      across multiple execution waves.
    </p>
  </div>

  <div className="allocation-status">
    <strong>
      {allocationWave > totalWaves
        ? "All tasks completed"
        : `Wave ${allocationWave} of ${totalWaves}`}
    </strong>

    <span>
      {allocationWave > totalWaves
        ? "Execution finished"
        : `${Math.min(
            totalSlots,
            currentTaskCount - (allocationWave - 1) * totalSlots
          )} tasks running`}
    </span>
  </div>

  <div className="executor-grid">
    {Array.from(
      { length: executorCount },
      (_, index) => index + 1
    ).map(executor => {
      const tasks = scheduledTasks.filter(
        task => task.executor === executor
      );

      return (
        <div className="executor-card" key={executor}>
          <strong>Executor {executor}</strong>
          <span>{coresPerExecutor} CPU execution slots</span>

          <div className="executor-capacity">
            {Array.from(
              { length: coresPerExecutor },
              (_, index) => index + 1
            ).map(slot => {
              const task = tasks.find(
                t =>
                  t.slot === slot &&
                  t.wave === allocationWave
              );

              const completedTask = tasks
                .filter(
                  t =>
                    t.slot === slot &&
                    t.wave < allocationWave
                )
                .sort((a, b) => b.wave - a.wave)[0];

              const displayedTask = task || completedTask;

              const status =
                task
                  ? "running"
                  : completedTask
                    ? "completed"
                    : "pending";

              return (
                <div
                  key={slot}
                  className={`execution-slot slot-${status}`}
                >
                  <small>CORE {slot}</small>

                  <strong>
                    {displayedTask
                      ? `Task ${displayedTask.id}`
                      : "Idle"}
                  </strong>

                  <span>
                    {status === "running"
                      ? "Running"
                      : status === "completed"
                        ? "Completed"
                        : "Waiting"}
                  </span>
                </div>
              );
            })}
          </div>
        </div>
      );
    })}
  </div>

  <div className="allocation-actions">
    <button
      onClick={() =>
        setAllocationWave(current =>
          Math.min(current + 1, totalWaves + 1)
        )
      }
      disabled={allocationWave > totalWaves}
    >
      Run next wave →
    </button>

    <button onClick={() => setAllocationWave(1)}>
      Reset
    </button>
  </div>

  <div className="spark-metrics">
  <div className="metrics-heading">
    <div>
      <span className="project-category">
        SPARK UI INSIGHTS
      </span>
      <h4>Execution Metrics</h4>
      <p>
        Understand how Spark reports job performance.
      </p>
    </div>

    <span className="simulator-badge">
      SIMULATED DATA
    </span>
  </div>

  <div className="metrics-grid">
    {demoMetrics.map(metric => (
      <div className="metric-card" key={metric.label}>
        <span>{metric.label}</span>
        <strong>{metric.value}</strong>
        <small>{metric.description}</small>
      </div>
    ))}
  </div>

  <div className="metrics-explanation">
    <strong>How to interpret these metrics</strong>

    <ul>
      <li>
        <b>Task duration:</b> Time taken by tasks to execute.
      </li>
      <li>
        <b>Shuffle read:</b> Data read by tasks after redistribution.
      </li>
      <li>
        <b>Shuffle write:</b> Data written during a shuffle operation.
      </li>
      <li>
        <b>Memory spill:</b> Intermediate data that exceeds available
        execution memory and spills to disk.
      </li>
      <li>
        <b>Disk spill:</b> Data written to disk when memory is insufficient.
      </li>
    </ul>
  </div>
</div>

  <div className="simulator-note">
    <strong>How task scheduling works</strong>
    <p>
      Stage {activeStage} has {currentTaskCount} tasks.
      The configured executors provide {totalSlots} CPU
      execution slots. Up to {runningTasks} tasks can run
      simultaneously. Remaining tasks wait for subsequent
      execution waves.
    </p>
  </div>
</div>
</div>


      <div className="simulator-note">
        <strong>How to interpret this simulation</strong>
        <p>
          This is a simplified execution model. Actual task
          scheduling, executor assignment, shuffle behavior and
          partition counts depend on the Spark plan, cluster
          resources, configuration and Adaptive Query Execution.
          A real Spark job may also have additional stages.
        </p>
      </div>
    </div>
  );
}


function SparkArchitectureFlow() {
  const [selectedNode, setSelectedNode] = useState("driver");

  const nodes = [
    {
      id: "driver",
      title: "Driver",
      subtitle: "Application coordinator",
      description:
        "The Driver creates the SparkSession, builds the execution plan, coordinates scheduling and monitors task execution.",
      detail:
        "Important components: DAG Scheduler, Task Scheduler and SparkContext."
    },
    {
      id: "job",
      title: "Job",
      subtitle: "Triggered by an action",
      description:
        "An action such as show(), count() or collect() triggers execution of the required computation.",
      detail:
        "One application can contain multiple jobs."
    },
    {
      id: "stage",
      title: "Stages",
      subtitle: "Separated by shuffle boundaries",
      description:
        "The DAG Scheduler divides a job into stages based on shuffle dependencies.",
      detail:
        "Narrow transformations can be pipelined within a stage. Wide dependencies generally introduce stage boundaries."
    },
    {
      id: "task",
      title: "Tasks",
      subtitle: "Unit of execution",
      description:
        "Tasks execute stage operations on individual partitions of data.",
      detail:
        "Typically, one task is created per partition for each stage."
    },
    {
      id: "executor",
      title: "Executors",
      subtitle: "Distributed workers",
      description:
        "Executors run tasks, process data and can cache data in memory or on disk.",
      detail:
        "Executors report task status and metrics back to the Driver."
    }
  ];

  const selected = nodes.find(
    node => node.id === selectedNode
  );

  return (
    <div className="spark-simulator architecture-explorer">
      <span className="project-category">
        SPARK INTERNALS
      </span>

      <h3>Spark Driver & DAG Architecture</h3>

      <p>
        Explore how Spark coordinates jobs, stages,
        tasks and distributed executors.
      </p>

      <div className="architecture-flow">
        {nodes.map((node, index) => (
          <Fragment key={node.id}>
            <button
              className={`architecture-node ${
                selectedNode === node.id ? "selected" : ""
              }`}
              onClick={() => setSelectedNode(node.id)}
            >
              <span>0{index + 1}</span>
              <strong>{node.title}</strong>
              <small>{node.subtitle}</small>
            </button>

            {index < nodes.length - 1 && (
              <div className="architecture-arrow">
                ↓
              </div>
            )}
          </Fragment>
        ))}
      </div>

      <div className="architecture-details">
        <span className="project-category">
          COMPONENT DETAILS
        </span>

        <h4>{selected.title}</h4>

        <p>{selected.description}</p>

        <div className="engineering-note">
          <Zap size={18} />
          <div>
            <strong>Technical insight</strong>
            <p>{selected.detail}</p>
          </div>
        </div>
      </div>
    </div>
  );
}


function SparkDAGDemo() {
  const [step, setStep] = useState(0);

  const steps = [
    "Ready to execute",
    "Driver creates the job",
    "Stage 1 tasks are running",
    "Shuffle boundary reached",
    "Stage 2 tasks are running",
    "Job completed"
  ];

  const runNext = () => {
    setStep(current => (current + 1) % steps.length);
  };

  const reset = () => setStep(0);

  return (
    <div className="spark-simulator dag-demo">
      <span className="project-category">LIVE EXECUTION DEMO</span>
      <h3>Animated Spark DAG Execution</h3>
      <p>
        Follow a Spark job as it moves through stages,
        shuffle and executor execution.
      </p>

      <div className="dag-status">
        <strong>{steps[step]}</strong>
        <span>STEP {step + 1} / {steps.length}</span>
      </div>

      <div className="dag-driver">
        <strong>Driver</strong>
        <small>Job scheduling and coordination</small>
      </div>

      <div className="dag-arrow">↓</div>

      <div className={`dag-stage ${step >= 2 ? "active" : ""}`}>
        <strong>Stage 1 · Filter</strong>
        <div className="dag-tasks">
          {[1, 2, 3, 4].map(task => (
            <div
              key={task}
              className={`dag-task ${
                step === 2
                  ? "running"
                  : step >= 3
                  ? "completed"
                  : ""
              }`}
            >
              Task {task}
            </div>
          ))}
        </div>
      </div>

      <div className={`dag-shuffle ${step >= 3 ? "active" : ""}`}>
        ↓ SHUFFLE BOUNDARY ↓
      </div>

      <div className={`dag-stage ${step >= 4 ? "active" : ""}`}>
        <strong>Stage 2 · GroupBy</strong>
        <div className="dag-tasks">
          {[1, 2].map(task => (
            <div
              key={task}
              className={`dag-task ${
                step === 4
                  ? "running"
                  : step >= 5
                  ? "completed"
                  : ""
              }`}
            >
              Task {task}
            </div>
          ))}
        </div>
      </div>

      <div className="dag-arrow">↓</div>

      <div className="dag-executors">
        <div className={step >= 2 ? "active" : ""}>
          <strong>Executor 1</strong>
          <small>Runs assigned tasks</small>
        </div>
        <div className={step >= 2 ? "active" : ""}>
          <strong>Executor 2</strong>
          <small>Runs assigned tasks</small>
        </div>
      </div>

      <div className="dag-controls">
        <button onClick={runNext}>
          Run next step →
        </button>
        <button onClick={reset}>
          Reset
        </button>
      </div>
    </div>
  );
}




function App() {
  const [activePipeline, setActivePipeline] = useState(-1);
  const [menuOpen, setMenuOpen] = useState(false);
  const [activePerformance, setActivePerformance] = useState(0);

  return (
    <div className="app">
      <nav className="navbar">
        <a href="#home" className="brand">
          <span className="brand-icon">D</span>
          <span>Data<span className="accent">Forge</span></span>
        </a>

        <button className="menu-toggle" onClick={() => setMenuOpen(!menuOpen)}>
          {menuOpen ? <X /> : <Menu />}
        </button>

        <div className={`nav-links ${menuOpen ? "open" : ""}`}>
          <a href="#about" onClick={() => setMenuOpen(false)}>About</a>
          <a href="#architecture" onClick={() => setMenuOpen(false)}>Architecture</a>
          <a href="#projects" onClick={() => setMenuOpen(false)}>Projects</a>
          <a href="#skills" onClick={() => setMenuOpen(false)}>Tech Stack</a>
          <a href="#contact" className="nav-contact" onClick={() => setMenuOpen(false)}>Contact ↗</a>
        </div>
      </nav>

      <main>
        <section className="hero" id="home">
          <div className="hero-content">
            <div className="eyebrow">
              <span className="status-dot"></span>
              DATA ENGINEERING PORTFOLIO
            </div>

            <h1>
              Engineering data.<br />
              <span className="gradient-text">Building intelligence.</span>
            </h1>

            <p className="hero-description">
              Exploring distributed systems, scalable ETL pipelines,
              cloud architecture and the engineering behind reliable data platforms.
            </p>

            <div className="hero-actions">
              <a href="#projects" className="primary-btn">
                Explore Projects <ArrowUpRight size={17} />
              </a>
              <a href="#architecture" className="secondary-btn">
                Explore Architecture
              </a>
            </div>

            <div className="hero-tags">
              <span>PYTHON</span><span>SQL</span><span>PYSPARK</span>
              <span>AWS</span><span>AIRFLOW</span>
            </div>
          </div>

          <div className="hero-visual">
            <div className="visual-glow"></div>
            <div className="terminal-window">
              <div className="terminal-header">
                <div className="terminal-dots"><i></i><i></i><i></i></div>
                <span>dataforge / pipeline.py</span>
                <Terminal size={15} />
              </div>
              <div className="terminal-body">
                <p className="terminal-muted"># Building a reliable data pipeline</p>
                <p><span className="code-purple">def</span> <span className="code-green">run_pipeline</span>():</p>
                <p className="indent"><span className="code-blue">extract</span> = read_source_data()</p>
                <p className="indent"><span className="code-blue">clean</span> = validate_and_clean(extract)</p>
                <p className="indent"><span className="code-blue">transform</span> = spark_process(clean)</p>
                <p className="indent">load_to_s3(transform)</p>
                <p className="indent"><span className="code-purple">return</span> <span className="code-green">"SUCCESS"</span></p>
                <div className="terminal-result">
                  <span className="status-dot"></span> PIPELINE EXECUTION SUCCESSFUL
                </div>
              </div>
            </div>
            <div className="floating-card">
              <Zap size={17} className="accent-icon" />
              <div><strong>Distributed Processing</strong><small>Built for scale</small></div>
            </div>
          </div>
        </section>

        <section className="stats">
          <div><strong>04+</strong><span>Years of experience*</span></div>
          <div><strong>ETL</strong><span>Pipeline engineering</span></div>
          <div><strong>Cloud</strong><span>Data infrastructure</span></div>
          <div><strong>Scale</strong><span>Distributed computing</span></div>
        </section>

        <section className="section about-section" id="about">
          <div className="section-label">01 / ABOUT</div>
          <div className="section-heading">
            <h2>Behind the <span className="accent">data.</span></h2>
            <p>
              A Data Engineer focused on building dependable data systems,
              transforming raw information into analytics-ready datasets
              and understanding how modern data platforms work.
            </p>
            <p className="small-note">
              *Experience and project details should be adjusted to accurately
              reflect your professional background.
            </p>
          </div>
        </section>

        <section className="section architecture-section" id="architecture">
          <div className="section-label">02 / SYSTEM DESIGN</div>
          <div className="section-title-row">
            <div>
              <h2>Inside the <span className="accent">pipeline.</span></h2>
              <p>Explore a typical end-to-end data engineering workflow.</p>
            </div>
            <span className="live-indicator"><span className="status-dot"></span> INTERACTIVE DEMO</span>
          </div>

          <div className="pipeline-container">
            {pipeline.map((item, index) => {
              const Icon = item.icon;
              return (
                <div className="pipeline-step-wrap" key={item.name}>
                  <button
                    className={`pipeline-step ${activePipeline === index ? "selected" : ""}`}
                    onClick={() => setActivePipeline(activePipeline === index ? -1 : index)}
                  >
                    <Icon size={23} />
                    <strong>{item.name}</strong>
                    <span>{item.detail}</span>
                  </button>
                  {index < pipeline.length - 1 && (
                    <ChevronRight className="pipeline-arrow" />
                  )}
                </div>
              );
            })}
          </div>

          
{activePipeline === -1 ? (
  <div className="pipeline-detail empty-detail">
    <Workflow size={20} />
    <span>Select any pipeline stage above to explore its implementation.</span>
  </div>
) : (
  <div className="pipeline-inspector">
    <div className="inspector-header">
      <div>
        <span className="project-category">
          PIPELINE STAGE 0{activePipeline + 1}
        </span>
        <h3>{pipeline[activePipeline].name}</h3>
        <p>{pipeline[activePipeline].description}</p>
      </div>
      <span className="inspector-status">
        <span className="status-dot"></span>
        DEMO
      </span>
    </div>

    <div className="inspector-flow">
      <div>
        <span>INPUT</span>
        <strong>{pipeline[activePipeline].input}</strong>
      </div>
      <ArrowUpRight size={18} />
      <div>
        <span>OUTPUT</span>
        <strong>{pipeline[activePipeline].output}</strong>
      </div>
    </div>

    <div className="code-panel">
      <div className="code-panel-header">
        <span>IMPLEMENTATION</span>
        <span>PYTHON / PYSPARK</span>
      </div>
      <pre><code>{pipeline[activePipeline].code}</code></pre>
    </div>
    

<div className="dataset-section">
  <div className="code-panel-header">
    <span>DATASET PREVIEW</span>
    <span>SAMPLE DATA</span>
  </div>

  {activePipeline === 0 || activePipeline === 1 ? (
    <div className="table-scroll">
      <table className="data-table">
        <thead>
          <tr>
            <th>ORDER ID</th>
            <th>CUSTOMER ID</th>
            <th>AMOUNT</th>
            <th>STATUS</th>
          </tr>
        </thead>
        <tbody>
          {sampleRows[
            activePipeline === 0 ? "Extract" : "Transform"
          ].map(row => (
            <tr key={row.order_id}>
              <td>{row.order_id}</td>
              <td>{row.customer_id}</td>
              <td>{row.amount}</td>
              <td>
                <span className={
                  row.status === "SUCCESS"
                    ? "table-success"
                    : "table-failed"
                }>
                  {row.status}
                </span>
              </td>
            </tr>
          ))}
        </tbody>
      </table>
    </div>
  ) : (
    <p className="dataset-placeholder">
      Dataset preview is available for the Extract and Transform stages.
    </p>
  )}
</div>

<div className="metrics-section">
  <div className="code-panel-header">
    <span>EXECUTION METRICS</span>
    <span>ILLUSTRATIVE DATA</span>
  </div>

  <div className="metrics-grid">
    <div className="metric-card">
      <span>INPUT RECORDS</span>
      <strong>{stageMetrics[pipeline[activePipeline].name].input}</strong>
    </div>
    <div className="metric-card">
      <span>OUTPUT RECORDS</span>
      <strong>{stageMetrics[pipeline[activePipeline].name].output}</strong>
    </div>
    <div className="metric-card">
      <span>REJECTED RECORDS</span>
      <strong className="rejected-value">
        {stageMetrics[pipeline[activePipeline].name].rejected}
      </strong>
    </div>
  </div>
</div>



<div className="engineering-note">
  <ShieldCheck size={19} />
  <div>
    <strong>Engineering considerations</strong>
    <p>{pipeline[activePipeline].engineering}</p>
  </div>
</div>

{activePipeline === 1 && (
  <div className="performance-lab">
    <div className="performance-heading">
      <div>
        <span className="project-category">
          SPARK INTERNALS
        </span>
        <h3>Performance Engineering Lab</h3>
        <p>Explore optimization techniques used in distributed data processing.</p>
      </div>
      <Zap size={25} />
    </div>

    <div className="performance-tabs">
      {pipeline[1].performance.map((item, index) => (
        <button
          key={item.title}
          className={`performance-tab ${
            activePerformance === index ? "active" : ""
          }`}
          onClick={() => setActivePerformance(index)}
        >
          0{index + 1} · {item.title}
        </button>
      ))}
    </div>

    <div className="performance-content">
      <h4>
        {pipeline[1].performance[activePerformance].title}
      </h4>

      <p>
        {pipeline[1].performance[activePerformance].description}
      </p>

      <div className="transformation-comparison">
        <div>
          <span>NARROW / LOW SHUFFLE</span>
          <strong>
            {pipeline[1].performance[activePerformance].narrow}
          </strong>
        </div>

        <div>
          <span>WIDE / SHUFFLE-INTENSIVE</span>
          <strong>
            {pipeline[1].performance[activePerformance].wide}
          </strong>
        </div>
      </div>

      <div className="code-panel">
        <div className="code-panel-header">
          <span>PYSPARK EXAMPLE</span>
          <span>PERFORMANCE</span>
        </div>
        <pre>
          <code>
            {pipeline[1].performance[activePerformance].code}
          </code>
        </pre>
      </div>

      <div className="engineering-note">
        <Zap size={19} />
        <div>
          <strong>Engineering insight</strong>
          <p>
            {pipeline[1].performance[activePerformance].insight}
          </p>
        </div>
      </div>
    </div>
  </div>
)}

{activePipeline === 1 && <SparkSimulator />}
{activePipeline === 1 && <SparkArchitectureFlow />}
{activePipeline === 1 && <SparkDAGDemo />}

</div>
)}


        </section>

        <section className="section projects-section" id="projects">
          <div className="section-label">03 / SELECTED WORK</div>
          <div className="section-title-row">
            <div>
              <h2>Engineering <span className="accent">projects.</span></h2>
              <p>Practical demonstrations of data engineering concepts.</p>
            </div>
            <span className="project-count">03 PROJECT CONCEPTS</span>
          </div>

          <div className="project-grid">
            {projects.map((project, index) => {
              const Icon = project.icon;
              return (
                <article className="project-card" key={project.title}>
                  <div className="project-top">
                    <Icon size={25} />
                    <span>0{index + 1}</span>
                  </div>
                  <span className="project-category">{project.category}</span>
                  <h3>{project.title}</h3>
                  <p>{project.description}</p>
                  <div className="project-stack">
                    {project.stack.map(tech => <span key={tech}>{tech}</span>)}
                  </div>
                  <div className="project-footer">PROJECT CONCEPT <ArrowUpRight size={16} /></div>
                </article>
              );
            })}
          </div>
        </section>

        <section className="section skills-section" id="skills">
          <div className="section-label">04 / TECHNOLOGY</div>
          <h2>The engineering <span className="accent">toolkit.</span></h2>
          <p>Technologies used across data processing, orchestration and cloud infrastructure.</p>
          <div className="tech-grid">
            {technologies.map((tech, index) => (
              <div className="tech-item" key={tech}>
                <span>0{index + 1}</span>{tech}
              </div>
            ))}
          </div>
        </section>

        <section className="contact-section" id="contact">
          <div className="section-label">05 / CONNECT</div>
          <h2>Let's build something <span className="gradient-text">meaningful.</span></h2>
          <p>Interested in data engineering, distributed systems and solving complex data problems.</p>
          <a className="primary-btn" href="https://github.com/" target="_blank" rel="noreferrer">
  Explore GitHub <ArrowUpRight size={17} />
</a>
        </section>
      </main>

      <footer>
        <a href="#home" className="brand"><span className="brand-icon">D</span>DataForge</a>
        <span>ENGINEERED WITH CURIOSITY · 2026</span>
        <a href="#home">BACK TO TOP ↑</a>
      </footer>
    </div>
  );
}

export default App;
