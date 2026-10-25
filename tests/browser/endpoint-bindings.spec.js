import { test, expect } from "@playwright/test";

test("a recorded offline Dashboard Run retains captured endpoint provenance after reload", async ({ page }) => {
  await page.goto("/");
  await page.getByRole("button", { name: "新建会话", exact: true }).click();
  await page.locator('#shell-toolbar [data-open-panel="mainbar"]').click();
  await page.getByRole("textbox", { name: "消息" }).fill("/skills off\n端点来源核对");
  const response = page.waitForResponse(result =>
    result.url().endsWith("/api/runs") && result.status() === 202);
  await page.getByRole("button", { name: "发送", exact: true }).click();
  const { run_id } = await (await response).json();
  await expect(page.getByRole("region", { name: "主对话" })).toContainText("已保存");
  const facts = await (await page.request.get(`/api/run-evidence?run_id=${run_id}`)).json();
  expect(facts.endpoint_bindings_status).toBe("available");
  expect(facts.endpoint_bindings.primary.endpoint_id).toBe("opencode-go");
  expect(facts.endpoint_bindings.primary.base_url).toBe("https://opencode.ai/zen/go/v1");
  expect(facts.endpoint_bindings.retrieval_gate.endpoint_id).toBe("opencode-go");
  await page.goto(`/runs/${run_id}`);
  for (const reload of [false, true]) {
    if (reload) await page.reload();
    const binding = page.locator(".run-endpoint-bindings");
    await expect(binding).toContainText("捕获的模型配置");
    await expect(binding).toContainText("主模型：opencode-go · 内置");
    await expect(binding).toContainText("辅助小模型：opencode-go · 内置");
    await expect(binding).toContainText("https://opencode.ai/zen/go/v1");
    await expect(binding).toContainText("实际调用以 Attempt 为准");
  }
});
