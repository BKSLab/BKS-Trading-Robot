export interface ChartExecutionMarker {
  id: string;
  candleTime: string;
  side: "Buy" | "Sell";
  label: string;
}
export interface ChartPriceLevel {
  id: string;
  price: string;
  label: string;
  kind: "order" | "requested-protection";
}
