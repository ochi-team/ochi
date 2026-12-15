import { Repeat } from "solid-js";
import { Skeleton } from "@kobalte/core/skeleton";

export default function LogsSkeleton() {
  return (
    <section aria-label="Logs" aria-busy="true" class="flex min-h-0 flex-1 flex-col">
      <div class="flex-1 overflow-hidden p-ds-12" aria-hidden="true">
        <Skeleton
          width={140}
          height={20}
          radius={4}
          class="shrink-0 bg-gray-3 motion-safe:data-animate:animate-pulse"
        />
        <div class="mt-ds-12 flex flex-col gap-ds-12">
          <Repeat count={12}>
            {() => (
              <div class="flex gap-ds-12">
                <Skeleton
                  width={96}
                  height={16}
                  radius={4}
                  class="shrink-0 bg-gray-3 motion-safe:data-animate:animate-pulse"
                />
                <Skeleton
                  width={48}
                  height={16}
                  radius={4}
                  class="shrink-0 bg-gray-3 motion-safe:data-animate:animate-pulse"
                />
                <Skeleton
                  height={16}
                  radius={4}
                  style={{ width: "60%" }}
                  class="shrink-0 bg-gray-3 motion-safe:data-animate:animate-pulse"
                />
              </div>
            )}
          </Repeat>
        </div>
      </div>
      <footer class="flex h-10 shrink-0 items-center border-t border-gray-6 px-ds-16 text-11 leading-14 text-gray-11">
        <span role="status">Running</span>
      </footer>
    </section>
  );
}
