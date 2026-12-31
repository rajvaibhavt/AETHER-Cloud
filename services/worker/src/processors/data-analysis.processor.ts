
export interface DataAnalysisPayload {
  numbers: number[];
  operation: "calculate_average";
  processing_delay_ms?: number;
}

export interface DataAnalysisResult {
  average: number;
  records_processed: number;
}

export async function processDataAnalysis(
  payload: DataAnalysisPayload
): Promise<DataAnalysisResult> {
  if (!Array.isArray(payload.numbers) || payload.numbers.length === 0) {
    throw new Error("Numbers array cannot be empty");
  }

  if (!payload.numbers.every(Number.isFinite)) {
    throw new Error("All values must be valid finite numbers");
  }

  if (payload.operation !== "calculate_average") {
    throw new Error("Unsupported data analysis operation");
  }

  const delay = payload.processing_delay_ms ?? 0;

  if (
    !Number.isInteger(delay) ||
    delay < 0 ||
    delay > 180_000
  ) {
    throw new Error("Invalid processing delay");
  }

  if (delay > 0) {
    console.log(`Simulating processing delay: ${delay}ms`);

    await new Promise<void>((resolve) => {
      setTimeout(resolve, delay);
    });
  }

  const total = payload.numbers.reduce(
    (sum, number) => sum + number,
    0
  );

  const average = total / payload.numbers.length;

  return {
    average,
    records_processed: payload.numbers.length,
  };
}
