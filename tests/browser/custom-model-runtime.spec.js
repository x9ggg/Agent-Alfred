import {test, expect} from '@playwright/test';
import {memoryServer} from './memory-server.js';
import {execFile} from 'node:child_process';
import {readFile, writeFile} from 'node:fs/promises';
import {resolve} from 'node:path';
import {promisify} from 'node:util';

const execute=promisify(execFile);

test('real Host creates, uses, repairs references and deletes a custom endpoint preserving history', async ({page}, testInfo) => {
  test.setTimeout(60000);
  const python=resolve('.venv/bin/python'), script=resolve('tests/browser/catalog_server.py');
  let legacySettings;
  const server = await memoryServer({script,prepare:async directory=>{
    await execute(python,[script,'--port','0','--state',directory,'--seed-legacy']);
    legacySettings=await readFile(directory+'/model_settings.json','utf8');
    await writeFile(directory+'/.env','RUNTIME_URL=https://second-offline.example/new/v2\nRUNTIME_KEY=runtime-synthetic-before\n');
  }});
  const reads = [];
  page.on('request', request => {
    if (new URL(request.url()).pathname === '/api/models') reads.push(request.url());
  });
  try {
    await page.goto(server.origin + '/connections');
    expect(await readFile(server.directory+'/model_settings.json','utf8')).toBe(legacySettings);
    const oldRun=await(await page.request.get(server.origin+'/api/run-evidence?run_id=pre-endpoint-run')).json();
    expect(oldRun.endpoint_bindings_status).toBe('unknown');
    expect(oldRun.endpoint_bindings).toBeNull();
    const endpointForm = page.getByRole('region', {name:'新建自定义端点', exact:true});
    await endpointForm.getByRole('textbox', {name:'端点显示名', exact:true}).fill('离线公共路径端点');
    await endpointForm.getByRole('textbox', {name:'Base URL', exact:true}).fill('https://offline.example/prefix/v1');
    await endpointForm.getByRole('combobox', {name:'认证方式', exact:true}).selectOption('none');
    const created = page.waitForResponse(response =>
      response.request().method() === 'POST' && new URL(response.url()).pathname === '/api/connections/endpoints');
    await endpointForm.getByRole('button', {name:'保存新端点', exact:true}).click();
    const {endpoint_id} = await (await created).json();
    await expect(endpointForm.getByRole('status')).toContainText('已确认保存');
    const upgraded=JSON.parse(await readFile(server.directory+'/model_settings.json','utf8'));
    expect(upgraded.schema_version).toBe(2);
    expect(upgraded.pins[0].price_override).toEqual({output:'0.25'});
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
    // The real CLI entry reopens the same state after the Dashboard releases
    // its lease. No second process borrows an already-owned state directory.
    let cliOutput;
    await server.restart({beforeStart:async()=>{
      cliOutput=(await execute(python,[script,'--port',new URL(server.origin).port,
        '--state',server.directory,'--cli-message','/skills off\nCLI 自定义端点路径'],
        {cwd:server.directory})).stdout;
    }});
    expect(cliOutput).toContain('dashboard on');
    const runs=await(await page.request.get(server.origin+'/api/runs?filter=all')).json();
    const cliRun=runs.runs.find(run=>run.gateway==='cli' && run.run_id!=='pre-endpoint-run');
    expect(cliRun).toBeTruthy();
    const cliEvidence=await(await page.request.get(server.origin+`/api/run-evidence?run_id=${cliRun.run_id}`)).json();
    expect(cliEvidence.endpoint_bindings.primary).toMatchObject({endpoint_id,model_id:'manual-runtime',wire_style:'anthropic',authentication_mode:'none'});
    expect(cliEvidence.attempts.length).toBeGreaterThan(0);
    // Explicitly enable a standard catalog, then select a catalog model.
    await page.goto(server.origin + '/connections');
    await page.locator(`[data-endpoint="${endpoint_id}"]`).getByRole('button', {name:'编辑端点', exact:true}).click();
    const edit=page.getByRole('region', {name:'编辑自定义端点', exact:true});
    await edit.getByRole('combobox',{name:'目录类型',exact:true}).selectOption('openai');
    await edit.getByRole('button',{name:'保存端点修改',exact:true}).click();
    await expect(edit.getByRole('status')).toContainText('已确认保存');
    await server.send('assert-catalog-count 0');
    await page.getByRole('navigation',{name:'主导航'}).getByRole('link',{name:'模型',exact:true}).click();
    await page.locator(`[data-endpoint="${endpoint_id}"]`).getByRole('button',{name:'展开此端点',exact:true}).click();
    const directoryRow=page.locator(`[data-model="${endpoint_id}:directory/Model"]`);
    await directoryRow.getByText('模型详情',{exact:true}).click();
    await directoryRow.getByRole('button',{name:'钉选',exact:true}).click();
    await expect(directoryRow).toContainText('已钉选');
    await directoryRow.getByRole('combobox',{name:'线路形状',exact:true}).selectOption('openai');
    await directoryRow.getByRole('button',{name:'保存线路',exact:true}).click();
    await expect(directoryRow.locator('[data-dimension="support"]')).toContainText('未验证');
    await page.getByRole('navigation',{name:'主导航'}).getByRole('link',{name:'连接',exact:true}).click();
    await page.locator(`[data-endpoint="${endpoint_id}"]`).getByRole('button',{name:'编辑端点',exact:true}).click();
    await edit.getByRole('textbox', {name:'端点显示名', exact:true}).fill('编辑后的离线端点');
    await edit.getByRole('combobox',{name:'Base URL 来源',exact:true}).selectOption('environment');
    await edit.getByRole('textbox',{name:'地址环境变量',exact:true}).fill('RUNTIME_URL');
    await edit.getByRole('combobox',{name:'认证方式',exact:true}).selectOption('environment');
    await edit.getByRole('textbox',{name:'密钥环境变量',exact:true}).fill('RUNTIME_KEY');
    await edit.getByRole('combobox',{name:'目录类型',exact:true}).selectOption('disabled');
    await edit.getByRole('button', {name:'保存端点修改', exact:true}).click();
    await expect(edit.getByRole('status')).toContainText('已确认保存');
    await writeFile(server.directory+'/.env','RUNTIME_URL=https://reread-offline.example/new/v3\nRUNTIME_KEY=runtime-synthetic-after\n');
    const reread=page.waitForResponse(r=>new URL(r.url()).pathname==='/api/connections/reread');
    await page.getByRole('button',{name:'重新读取 .env',exact:true}).click();
    expect((await reread).status()).toBe(200);
    await page.getByRole('button', {name:'新建会话', exact:true}).click();
    const input=page.getByRole('textbox', {name:'消息'});
    if(!await input.isVisible())await page.locator('#shell-toolbar [data-open-panel="mainbar"]').click();
    await input.fill('/skills off\n编辑后的离线路径');
    const next=page.waitForResponse(response => new URL(response.url()).pathname === '/api/runs' && response.status() === 202);
    await page.getByRole('button', {name:'发送', exact:true}).click();
    const nextRun=await (await next).json();
    await expect(page.getByRole('region', {name:'主对话'})).toContainText('已保存');
    const newEvidence=await (await page.request.get(server.origin + `/api/run-evidence?run_id=${nextRun.run_id}`)).json();
    expect(newEvidence.endpoint_bindings.primary).toMatchObject({endpoint_id,display_name:'编辑后的离线端点',base_url:'https://reread-offline.example/new/v3',endpoint_revision:3,authentication_mode:'environment'});
    expect(newEvidence.endpoint_bindings.primary.effective_generation).not.toBe(evidence.endpoint_bindings.primary.effective_generation);
    const oldEvidence=await (await page.request.get(server.origin + `/api/run-evidence?run_id=${run_id}`)).json();
    expect(oldEvidence.endpoint_bindings).toEqual(evidence.endpoint_bindings);
    await page.goto(server.origin + `/runs/${run_id}`);
    await server.restart();
    await page.reload();
    await expect(page.locator('.run-endpoint-bindings')).toContainText('https://offline.example/prefix/v1');
    const restored = await (await page.request.get(server.origin + '/api/models')).json();
    expect(restored.assignments).toEqual(models.assignments);
    const {csrf_token}=await (await page.request.get(server.origin+'/api/entry')).json();
    const costSnapshot=await (await page.request.post(server.origin+'/api/ops/snapshots',{headers:{'x-agent-alfred-csrf':csrf_token},data:{range:'all',timezone:'UTC'}})).json();
    const fixedEvidenceURL=server.origin+'/api/run-evidence?'+new URLSearchParams({run_id,snapshot_id:costSnapshot.snapshot_id});
    const fixedEvidence=await (await page.request.get(fixedEvidenceURL)).json();
    await page.goto(server.origin+'/connections');
    const endpoint=page.locator(`[data-endpoint="${endpoint_id}"]`);
    await endpoint.getByRole('button',{name:'删除端点',exact:true}).click();
    const deletion=page.getByRole('region',{name:'删除自定义端点',exact:true});
    await deletion.getByRole('button',{name:'核对删除影响',exact:true}).click();
    await expect(deletion).toContainText('编辑后的离线端点 · '+endpoint_id);
    await expect(deletion).toContainText('manual-runtime · 已钉选 · 主模型、辅助小模型');
    await expect(deletion.getByRole('button',{name:'确认删除端点',exact:true})).toBeDisabled();
    for(const [width,height] of [[1440,900],[1280,800],[390,844],[320,800]]) {
      await page.setViewportSize({width,height});
      await deletion.scrollIntoViewIfNeeded();
      expect(await page.evaluate(()=>document.documentElement.scrollWidth<=window.innerWidth)).toBe(true);
      const path=testInfo.outputPath(`endpoint-delete-${width}x${height}.png`);
      await page.screenshot({path,fullPage:true});
      await testInfo.attach(`endpoint-delete-${width}`,{path,contentType:'image/png'});
    }
    await page.setViewportSize({width:1280,height:800});
    await deletion.getByRole('link',{name:'到 Models 修复指派与钉选',exact:true}).click();
    const original=page.locator('[data-model="opencode-go:deepseek-v4-flash"]');
    await original.getByText('模型详情',{exact:true}).click();
    await original.getByRole('button',{name:'指派为主模型',exact:true}).click();
    await expect(page.getByRole('region',{name:'模型指派',exact:true})).toContainText('主模型：opencode-go / deepseek-v4-flash');
    await original.getByRole('button',{name:'指派为检索门',exact:true}).click();
    await expect(page.getByRole('region',{name:'模型指派',exact:true})).toContainText('辅助小模型：opencode-go / deepseek-v4-flash');
    await row.getByText('模型详情',{exact:true}).click();
    await row.getByRole('button',{name:'取消钉选',exact:true}).click();
    await expect(row).toHaveCount(0);
    await directoryRow.getByText('模型详情',{exact:true}).click();
    await directoryRow.getByRole('button',{name:'取消钉选',exact:true}).click();
    await expect(directoryRow).toHaveCount(0);
    await page.getByRole('navigation',{name:'主导航'}).getByRole('link',{name:'连接',exact:true}).click();
    await endpoint.getByRole('button',{name:'删除端点',exact:true}).click();
    await deletion.getByRole('button',{name:'核对删除影响',exact:true}).click();
    await expect(deletion.getByRole('status')).toContainText('当前身份、版本与影响已核对');
    await deletion.getByRole('checkbox').check();
    await deletion.getByRole('button',{name:'确认删除端点',exact:true}).focus();
    const removed=page.waitForResponse(response=>response.request().method()==='POST' && new URL(response.url()).pathname==='/api/connections/endpoints');
    await page.keyboard.press('Enter');
    expect((await removed).status()).toBe(200);
    await expect(deletion.getByRole('status')).toContainText('已确认删除');
    await expect(deletion.getByRole('status')).toBeFocused();
    await expect(endpoint).toHaveCount(0);
    const after=await (await page.request.get(fixedEvidenceURL)).json();
    expect(after.endpoint_bindings).toEqual(evidence.endpoint_bindings);
    expect(after.attempts).toEqual(fixedEvidence.attempts);
    expect(after.accounting_snapshot).toEqual(fixedEvidence.accounting_snapshot);
    await server.restart();
    await page.goto(server.origin+`/runs/${run_id}`);
    await expect(page.locator('.run-endpoint-bindings')).toContainText('离线公共路径端点 · 自定义');
    await expect(page.locator('.run-endpoint-bindings')).toContainText('https://offline.example/prefix/v1');
    const tombstone=await (await page.request.get(server.origin+'/api/connections/endpoints?'+new URLSearchParams({endpoint_id}))).json();
    expect(tombstone).toMatchObject({status:'deleted',endpoint_id,endpoint_revision:3});
    const legacy=await(await page.request.get(server.origin+'/api/run-evidence?run_id=pre-endpoint-run')).json();
    expect(legacy.endpoint_bindings_status).toBe('unknown');
    expect(legacy.endpoint_bindings).toBeNull();
    const savedCLI=await(await page.request.get(server.origin+`/api/run-evidence?run_id=${cliRun.run_id}`)).json();
    expect(savedCLI.endpoint_bindings).toEqual(cliEvidence.endpoint_bindings);
  } finally {
    await server.close();
  }
});
