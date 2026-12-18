import "@testing-library/jest-dom/vitest";
import { render, screen } from "@testing-library/react";
import { describe, expect, it } from "vitest";

import { EmptyState, ErrorState, LoadingState } from "../StateViews";

describe("StateViews", () => {
  it("renders loading, error, and empty states", () => {
    const { rerender } = render(<LoadingState message="Fetching workflows..." />);
    expect(screen.getByText("Fetching workflows...")).toBeInTheDocument();

    rerender(<ErrorState message="API unreachable" />);
    expect(screen.getByText("Unable to load data")).toBeInTheDocument();
    expect(screen.getByText("API unreachable")).toBeInTheDocument();

    rerender(<EmptyState title="No workflows" description="Create one to begin." />);
    expect(screen.getByText("No workflows")).toBeInTheDocument();
    expect(screen.getByText("Create one to begin.")).toBeInTheDocument();
  });
});
