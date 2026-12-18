
import { render, screen } from "@testing-library/react";
import { describe, expect, it } from "vitest";

import { PhaseBadge } from "../PhaseBadge";

describe("PhaseBadge", () => {
  it("renders workflow and stage phase labels", () => {
    render(<PhaseBadge phase="WaitingApproval" />);

    expect(screen.getByText("WaitingApproval")).toBeTruthy();
  });
});
