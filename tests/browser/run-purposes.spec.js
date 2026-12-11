import {test, expect} from '@playwright/test';

test('Overview, Run list and details distinguish all known purposes from an unknown purpose', async ({page}) => {
  // These are the closed Run purpose values from _schema/contracts.py, plus a
  // future value. Only the HTTP read payload is controlled; renderers are real.
  const purposes = [
    ['chat', '普通聊天', 'purpose-chat'],
    ['inference_probe', '推理探针', 'purpose-inference_probe'],
    ['consolidation', '记忆提炼', 'purpose-consolidation'],
    ['aggregation', '手动聚合', 'purpose-aggregation'],
    ['future-purpose', null, 'purpose-future-purpose'],
    ['future-<img src=x onerror=alert(1)>&"\'', null, 'purpose-future-html'],
  ];
  const runs = purposes.map(([purpose, label, runId]) => ({
    run_id: runId,
    purpose,
    purpose_known: label !== null,
    filter: ['chat', 'aggregation'].includes(purpose) ? 'chat' : 'system',
    gateway: 'cli',
    session_id: null,
    admission_state: 'admitted',
    phase: 'finished',
    outcome: 'completed',
    recording_state: 'recorded',
    accepted_at: '2026-10-09T00:00:00+00:00',
    started_at: '2026-10-09T00:00:00+00:00',
    finished_at: '2026-10-09T00:00:01+00:00',
  }));
  const listing = {filter: 'all', runs, non_terminal: null, next_cursor: null};
  await page.route('**/api/runs?*', route => route.fulfill({json: listing}));
  await page.route('**/api/runs/locate/*', route => route.fulfill({json: listing}));
  await page.route('**/api/run-evidence?*', route => route.fulfill({json: {
    run_id: new URL(route.request().url()).searchParams.get('run_id'),
    trace_status: 'unavailable', events: [], attempts: [],
  }}));
  let overviewReads = 0;
  await page.route('**/api/overview/recent-runs?*', async route => {
    const response = await route.fetch();
    const body = await response.json();
    const windowRuns = overviewReads++ === 0 ? runs : runs.slice(1);
    await route.fulfill({response, json: {...body, runs: windowRuns}});
  });

  await page.goto('/overview');
  // Overview caps finished history cards at 5; verify the first 5 purposes,
  // then refresh the window to verify the 6th HTML-character unknown purpose.
  for (const [index, windowPurposes] of [purposes.slice(0, 5), purposes.slice(1, 6)].entries()) {
    if (index > 0) {
      await page.getByRole('button', {name: '刷新最近运行', exact: true}).click();
    }
    await expect(page.locator('.overview-run')).toHaveCount(5);
    for (const [purpose, label, runId] of windowPurposes) {
      const card = page.locator(`.overview-run[data-run-id="${runId}"]`);
      await expect(card).toContainText(label ?? `未知用途：${purpose}`);
      await expect(card.locator('img')).toHaveCount(0);
      if (label !== null) await expect(card).not.toContainText('未知用途');
    }
  }
  await page.getByRole('link', {name: '查看全部运行', exact: true}).click();
  for (const [purpose, label, runId] of purposes) {
    const expected = label === null ? `${purpose}（未知用途）` : `${label}（${purpose}）`;
    const row = page.getByRole('table', {name: '运行记录'}).locator(`[data-source-id="${runId}"]`);
    await expect(row.getByText(expected, {exact: true})).toBeVisible();
    await expect(row.locator('img')).toHaveCount(0);
  }
  // Read each detail directly: restoring a list source has a separate identity
  // contract and is covered by the source-navigation tests.
  for (const [purpose, label, runId] of purposes) {
    const expected = label === null ? `${purpose}（未知用途）` : `${label}（${purpose}）`;
    await page.goto(`/runs/${encodeURIComponent(runId)}?filter=all`);
    const summary = page.getByRole('region', {name: '运行摘要', exact: true});
    await expect(summary.getByText(expected, {exact: true})).toBeVisible();
    await expect(summary.locator('img')).toHaveCount(0);
    if (label !== null) await expect(summary).not.toContainText('未知用途');
  }
});
