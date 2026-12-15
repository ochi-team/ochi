interface SkeletonProps {
  width?: number | string;
  height?: number;
  radius?: number;
  circle?: boolean;
  animate?: boolean;
}

export default function Skeleton(props: SkeletonProps) {
  return (
    <div
      aria-hidden="true"
      class="shrink-0 bg-gray-3 motion-safe:data-animate:animate-pulse"
      data-animate={props.animate !== false || undefined}
      style={{
        width: props.circle ? `${props.height ?? 16}px` : dimension(props.width ?? "100%"),
        height: `${props.height ?? 16}px`,
        "border-radius": props.circle ? "9999px" : `${props.radius ?? 4}px`,
      }}
    />
  );
}

function dimension(value: number | string) {
  if (typeof value === "number") return `${value}px`;
  return value;
}
