import {test, expect} from '@playwright/test';
import {memoryServer} from './memory-server.js';

test('real Host creates, manually pins, assigns and records a custom offline Run', async ({page}) => {
  const server = await memoryServer();
  const reads = [];
  page.on('request', request => {
    if (new URL(request.url()).pathname === '/api/models') reads.push(request.url());
  });
  try {
    await page.goto(server.origin + '/connections');
    const endpointForm = page.getByRole('region', {name:'新建自定义端点', exact:true});
    await endpointForm.getByRole('textbox', {name:'端点显示名', exact:true}).fill('离线公共路径端点');
    await endpointForm.getByRole('textbox', {name:'Base URL', exact:true}).fill('https://offline.example/prefix/v1');
    await endpointForm.getByRole('combobox', {name:'认证方式', exact:true}).selectOption('none');
    const created = page.waitForResponse(response =>
      response.request().method() === 'POST' && new URL(response.url()).pathname === '/api/connections/endpoints');
    await endpointForm.getByRole('button', {name:'保存新端点', exact:true}).click();
    const {endpoint_id} = await (await created).json();
    await expect(endpointForm.getByRole('status')).toContainText('已确认保存');
    await page.getByRole('navigation', {name:'主导航'}).getByRole('link', {name:'模型', exact:true}).click();
    const form = page.getByRole('region', {name:'手动添加模型', exact:true});
    await form.getByRole('combobox', {name:'模型端点', exact:true}).selectOption(endpoint_id);
    await form.getByRole('textbox', {name:'模型 ID', exact:true}).fill('manual-runtime');
    await form.getByRole('combobox', {name:'协议（必选）', exact:true}).selectOption('anthropic');
    await form.getByRole('button', {name:'保存并钉选模型', exact:true}).click();
    await expect(form.getByRole('status')).toContainText('已确认钉选');
    const row = page.locator(`[data-model="${endpoint_id}:manual-runtime"]`);
    await expect(row.locator('[data-dimension="support"]')).toContainText('未验证');
    await row.getByText('模型详情', {exact:true}).click();
    await row.getByRole('button', {name:'指派为主模型', exact:true}).click();
    await expect(page.getByRole('region', {name:'模型指派', exact:true})).toContainText(`主模型：${endpoint_id} / manual-runtime`);
    await row.getByRole('button', {name:'指派为检索门', exact:true}).click();
    await expect(page.getByRole('region', {name:'模型指派', exact:true})).toContainText(`辅助小模型：${endpoint_id} / manual-runtime`);
    const models = await (await page.request.get(server.origin + '/api/models')).json();
    const model = models.endpoints.find(endpoint => endpoint.endpoint_id === endpoint_id).models[0];
    expect(model.wire_style_source).toBe('user_declared');
    expect(model.support).toBe('unknown');
    expect(model.probe_enabled).toBe(true);
    expect(reads.every(url => !new URL(url).searchParams.has('expand'))).toBe(true);
    // This model is injected offline; the real Host still owns admission,
    // frozen role bindings, Attempt recording, HTTP/SSE and source evidence.
    await page.getByRole('button', {name:'新建会话', exact:true}).click();
    await page.locator('#shell-toolbar [data-open-panel="mainbar"]').click();
    await page.getByRole('textbox', {name:'消息'}).fill('/skills off\n自定义端点离线路径');
    const accepted = page.waitForResponse(response =>
      new URL(response.url()).pathname === '/api/runs' && response.status() === 202);
    await page.getByRole('button', {name:'发送', exact:true}).click();
    const {run_id} = await (await accepted).json();
    await expect(page.getByRole('region', {name:'主对话'})).toContainText('已保存');
    const evidence = await (await page.request.get(server.origin + `/api/run-evidence?run_id=${run_id}`)).json();
    expect(evidence.endpoint_bindings_status).toBe('available');
    for (const role of ['primary', 'retrieval_gate']) {
      expect(evidence.endpoint_bindings[role]).toMatchObject({
        endpoint_id, model_id:'manual-runtime', origin:'custom',
        display_name:'离线公共路径端点', wire_style:'anthropic',
        authentication_mode:'none', base_url:'https://offline.example/prefix/v1',
      });
    }
    expect(evidence.attempts.length).toBeGreaterThan(0);
    await page.goto(server.origin + `/runs/${run_id}`);
    await expect(page.locator('.run-endpoint-bindings')).toContainText('离线公共路径端点 · 自定义');
    await expect(page.locator('.run-endpoint-bindings')).toContainText('实际调用以 Attempt 为准');
    await page.goto(server.origin + '/connections');
    await page.locator(`[data-endpoint="${endpoint_id}"]`).getByRole('button', {name:'编辑端点', exact:true}).click();
    const edit=page.getByRole('region', {name:'编辑自定义端点', exact:true});
    await edit.getByRole('textbox', {name:'端点显示名', exact:true}).fill('编辑后的离线端点');
    await edit.getByRole('textbox', {name:'Base URL', exact:true}).fill('https://second-offline.example/new/v2');
    await edit.getByRole('button', {name:'保存端点修改', exact:true}).click();
    await expect(edit.getByRole('status')).toContainText('已确认保存');
    await page.getByRole('button', {name:'新建会话', exact:true}).click();
    const input=page.getByRole('textbox', {name:'消息'});
    if(!await input.isVisible())await page.locator('#shell-toolbar [data-open-panel="mainbar"]').click();
    await input.fill('/skills off\n编辑后的离线路径');
    const next=page.waitForResponse(response => new URL(response.url()).pathname === '/api/runs' && response.status() === 202);
    await page.getByRole('button', {name:'发送', exact:true}).click();
    const nextRun=await (await next).json();
    await expect(page.getByRole('region', {name:'主对话'})).toContainText('已保存');
    const newEvidence=await (await page.request.get(server.origin + `/api/run-evidence?run_id=${nextRun.run_id}`)).json();
    expect(newEvidence.endpoint_bindings.primary).toMatchObject({endpoint_id,display_name:'编辑后的离线端点',base_url:'https://second-offline.example/new/v2',endpoint_revision:2});
    expect(newEvidence.endpoint_bindings.primary.effective_generation).not.toBe(evidence.endpoint_bindings.primary.effective_generation);
    const oldEvidence=await (await page.request.get(server.origin + `/api/run-evidence?run_id=${run_id}`)).json();
    expect(oldEvidence.endpoint_bindings).toEqual(evidence.endpoint_bindings);
    await page.goto(server.origin + `/runs/${run_id}`);
    await server.restart();
    await page.reload();
    await expect(page.locator('.run-endpoint-bindings')).toContainText('https://offline.example/prefix/v1');
    const restored = await (await page.request.get(server.origin + '/api/models')).json();
    expect(restored.assignments).toEqual(models.assignments);
  } finally {
    await server.close();
  }
});
