import subprocess
import sys
from dataclasses import dataclass


# =========================================================
# 1. PIPELINE STEP DEFINITION
# =========================================================


@dataclass(frozen=True)
class PipelineStep:
    """
    Defines one executable step in the NORTHSTAR pipeline.
    """

    name: str
    module: str


# =========================================================
# 2. PIPELINE ORDER
# =========================================================


PIPELINE_STEPS = [
    PipelineStep(
        name="Bronze Ingestion",
        module="northstar.ingestion.bronze",
    ),
    PipelineStep(
        name="Silver Orders",
        module="northstar.transformations.silver_orders",
    ),
    PipelineStep(
        name="Silver Products",
        module="northstar.transformations.silver_products",
    ),
    PipelineStep(
        name="Silver Inventory",
        module="northstar.transformations.silver_inventory",
    ),
    PipelineStep(
        name="Gold Daily Product Performance",
        module=(
            "northstar.transformations."
            "gold_daily_product_performance"
        ),
    ),
]


# =========================================================
# 3. RUN ONE PIPELINE STEP
# =========================================================


def run_step(step: PipelineStep) -> None:
    """
    Execute one NORTHSTAR pipeline step.

    If the step fails, subprocess.run(..., check=True)
    raises an exception and the pipeline stops.
    """

    print("\n" + "=" * 70)
    print(f"STARTING: {step.name}")
    print("=" * 70)

    subprocess.run(
        [
            sys.executable,
            "-m",
            step.module,
        ],
        check=True,
    )

    print("\n" + "-" * 70)
    print(f"COMPLETED: {step.name}")
    print("-" * 70)


# =========================================================
# 4. RUN THE COMPLETE PIPELINE
# =========================================================


def run_pipeline() -> None:
    """
    Execute the NORTHSTAR pipeline in dependency order.
    """

    print("\nNORTHSTAR PIPELINE STARTING")

    for step in PIPELINE_STEPS:
        run_step(step)

    print("\n" + "=" * 70)
    print("✅ NORTHSTAR PIPELINE COMPLETED SUCCESSFULLY")
    print("=" * 70)


# =========================================================
# 5. ENTRY POINT
# =========================================================


if __name__ == "__main__":
    run_pipeline()