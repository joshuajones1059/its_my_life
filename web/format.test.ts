import { describe, expect, it } from "vitest";
import { cost, kwh, localViewingDate, shiftDate, status } from "./format";

describe("dashboard formatting", () => {
  it("rolls the viewing date at New York midnight", () => {
    expect(localViewingDate(new Date("2026-11-29T04:59:59Z"))).toBe("2026-11-28");
    expect(localViewingDate(new Date("2026-11-29T05:00:00Z"))).toBe("2026-11-29");
    expect(shiftDate("2026-03-09", -1)).toBe("2026-03-08");
  });

  it("preserves recorded zero, missing readings and the illustrative USD rate", () => {
    expect(kwh(0)).toBe("0.0");
    expect(kwh(null)).toBe("—");
    expect(cost(1000, 24)).toBe("$0.24");
    expect(cost(0, 24)).toBe("$0.00");
    expect(cost(null, 24)).toBe("—");
    expect(status({ wh: 0, recorded: 1, expected: 1 })).toBe("Complete");
    expect(status({ wh: null, recorded: 0, expected: 1 })).toBe("No readings");
  });
});
