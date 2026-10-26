import {test,expect} from '@playwright/test';
import {manualModels} from './manual-model-fixture.js';
import {memoryServer} from './memory-server.js';

const manual=page=>page.getByRole('region',{name:'手动添加模型',exact:true});
async function fill(page,model='opaque-model:Case/1',style='openai',endpoint='custom-unconfigured') {
  const form=manual(page);
  await form.getByRole('combobox',{name:'模型端点',exact:true}).selectOption(endpoint);
  await form.getByRole('textbox',{name:'模型 ID',exact:true}).fill(model);
  if(style)await form.getByRole('combobox',{name:'协议（必选）',exact:true}).selectOption(style);
  return form;
}

test('manual pin chooses a protocol explicitly and assignments stay separate even when unconfigured',async({page})=>{
  const fixture=await manualModels(page);await page.goto('/models');
  const form=await fill(page,'opaque-model:Case/1','');
  const save=form.getByRole('button',{name:'保存并钉选模型',exact:true});
  await expect(save).toBeDisabled();
  await expect(form.getByRole('combobox',{name:'协议（必选）',exact:true})).toHaveValue('');
  await expect(form).toContainText('base_url_missing');
  await expect(form.getByRole('combobox',{name:'模型端点',exact:true}).locator('option[value="legacy-missing"]')).toHaveCount(0);
  await form.getByRole('combobox',{name:'协议（必选）',exact:true}).selectOption('anthropic');
  await save.focus();await page.keyboard.press('Enter');
  await expect(form.getByRole('status')).toContainText('已确认钉选');
  await expect(form.getByRole('status')).toBeFocused();
  await expect(page.locator('.settings-toolbar [role="status"]')).toContainText('设置 revision 1');
  expect(fixture.state.posts).toEqual([{op:'pin',expected_revision:0,endpoint_id:'custom-unconfigured',model_id:'opaque-model:Case/1',wire_style_override:'anthropic'}]);
  const row=page.locator('[data-model="custom-unconfigured:opaque-model:Case/1"]');
  await expect(row.locator('[data-dimension="support"]')).toContainText('未验证');
  await row.getByText('模型详情',{exact:true}).click();
  await expect(row).toContainText('user_declared');
  await expect(row.getByRole('button',{name:'指派为主模型',exact:true})).toBeEnabled();
  await row.getByRole('button',{name:'指派为主模型',exact:true}).click();
  await expect(page.getByRole('region',{name:'模型指派',exact:true})).toContainText('主模型：custom-unconfigured / opaque-model:Case/1');
  await row.getByRole('button',{name:'指派为检索门',exact:true}).click();
  await expect(page.getByRole('region',{name:'模型指派',exact:true})).toContainText('辅助小模型：custom-unconfigured / opaque-model:Case/1');
  expect(fixture.state.posts.map(p=>p.op)).toEqual(['pin','assign','assign']);
  expect(fixture.state.calls).toEqual([]);
  expect(fixture.state.reads.every(url=>!new URL(url).searchParams.has('expand'))).toBe(true);
  // The same opaque ID under another endpoint is a separate model record.
  await fill(page,'opaque-model:Case/1','openai','custom-offline');await save.click();
  await expect(form.getByRole('status')).toContainText('已确认钉选');
  expect(fixture.snapshot().endpoints.filter(e=>e.origin==='custom').map(e=>e.models[0]?.wire_style)).toEqual(['openai','anthropic']);
  expect(fixture.snapshot().assignments.primary.endpoint_id).toBe('custom-unconfigured');
});

test('late atomic pin receipts preserve new edits, selection, narrow layouts and leave protection',async({page},testInfo)=>{
  const fixture=await manualModels(page);await page.goto('/models');
  const form=await fill(page,'submitted-model','openai');
  let release,arrive;const held=new Promise(resolve=>release=resolve),arrived=new Promise(resolve=>arrive=resolve);
  fixture.state.writeHandler=async(route,result,{send})=>{arrive();await held;await send(route,result.body,result.status);};
  try {
    await form.getByRole('button',{name:'保存并钉选模型',exact:true}).click();await arrived;
    const input=form.getByRole('textbox',{name:'模型 ID',exact:true});
    await input.fill('successor-model');
    await form.getByRole('combobox',{name:'协议（必选）',exact:true}).selectOption('anthropic');
    await input.focus();await input.evaluate(el=>el.setSelectionRange(1,4));release();
    await expect(form.getByRole('status')).toContainText('还有新编辑');
    await expect(input).toHaveValue('successor-model');await expect(input).toBeFocused();
    expect(await input.evaluate(el=>[el.selectionStart,el.selectionEnd])).toEqual([1,4]);
    await expect(form.getByRole('combobox',{name:'协议（必选）',exact:true})).toHaveValue('anthropic');
    await page.keyboard.press('Tab');await expect(form.getByRole('combobox',{name:'协议（必选）',exact:true})).toBeFocused();
    for(const [width,height] of [[1440,900],[1280,800],[390,844],[320,800]]) {
      await page.setViewportSize({width,height});await input.scrollIntoViewIfNeeded();
      await input.focus();await expect(input).toBeFocused();
      expect(await input.evaluate(el=>getComputedStyle(el).outlineWidth)).toBe('3px');
      expect(await page.evaluate(()=>document.documentElement.scrollWidth<=window.innerWidth)).toBe(true);
      const path=testInfo.outputPath(`manual-model-${width}x${height}.png`);await page.screenshot({path,fullPage:true});await testInfo.attach(`manual-model-${width}`,{path,contentType:'image/png'});
      const save=form.getByRole('button',{name:'保存并钉选模型',exact:true});await save.focus();await save.scrollIntoViewIfNeeded();
      await expect(save).toBeFocused();
      const actionsPath=testInfo.outputPath(`manual-model-${width}x${height}-actions.png`);await page.screenshot({path:actionsPath,fullPage:true});await testInfo.attach(`manual-model-actions-${width}`,{path:actionsPath,contentType:'image/png'});
    }
    await page.getByRole('button',{name:'打开导航',exact:true}).first().click();
    const link=page.getByRole('navigation',{name:'主导航'}).getByRole('link',{name:'连接',exact:true});await link.click();
    const dialog=page.getByRole('dialog',{name:'离开当前页面？'});
    await expect(dialog.getByRole('button',{name:'留在此页',exact:true})).toBeFocused();
    await page.keyboard.press('Escape');await expect(link).toBeFocused();
    await page.getByRole('button',{name:'关闭导航',exact:true}).click();await expect(input).toHaveValue('successor-model');
    expect(fixture.state.posts).toHaveLength(1);expect(fixture.state.calls).toEqual([]);
  } finally {release();}
});

test('lost pin response keeps the frozen target until fresh comparison and explicit adoption',async({page})=>{
  const fixture=await manualModels(page);await page.goto('/models');const form=await fill(page,'submitted-model');
  const save=form.getByRole('button',{name:'保存并钉选模型',exact:true});
  const compare=form.getByRole('button',{name:'核对手动钉选结果',exact:true});
  const adopt=form.getByRole('button',{name:'基于当前版本继续编辑',exact:true});
  let release,arrive;const held=new Promise(resolve=>release=resolve),arrived=new Promise(resolve=>arrive=resolve);
  const stale=fixture.snapshot();
  fixture.state.readHandler=async(route,{send})=>{arrive();await held;await send(route,stale);};
  fixture.state.writeHandler=route=>route.abort();
  try {
    await page.getByRole('button',{name:'核对当前模型设置',exact:true}).click();await arrived;
    await save.click();await expect(form.getByRole('status')).toContainText('结果未确认');
    await form.getByRole('textbox',{name:'模型 ID',exact:true}).fill('successor-model');
    release();await expect(adopt).toBeDisabled();
    await expect(form).toContainText('submitted-model');
    fixture.state.readHandler=route=>route.abort();await compare.click();
    await expect(form.getByRole('status')).toContainText('无法安全采用');await expect(adopt).toBeDisabled();
    fixture.state.readHandler=null;await compare.click();await expect(adopt).toBeEnabled();
    await expect(form).toContainText('已钉选 · openai / user_declared');
    await expect(save).toBeDisabled();expect(fixture.state.posts).toHaveLength(1);
    await adopt.click();await expect(form.getByRole('textbox',{name:'模型 ID',exact:true})).toHaveValue('successor-model');
    fixture.state.writeHandler=null;await save.click();await expect(form.getByRole('status')).toContainText('已确认钉选');
    expect(fixture.state.posts.map(p=>[p.model_id,p.expected_revision])).toEqual([['submitted-model',0],['successor-model',1]]);
    await page.evaluate(()=>window.dispatchEvent(new Event('focus')));
    await page.getByRole('navigation',{name:'主导航'}).getByRole('link',{name:'连接',exact:true}).click();
    await page.getByRole('navigation',{name:'主导航'}).getByRole('link',{name:'模型',exact:true}).click();
    expect(fixture.state.posts).toHaveLength(2);expect(fixture.state.calls).toEqual([]);
  } finally {release();}
});

test('two tabs retain their pin baseline through a conflict and a failed comparison',async({page,context})=>{
  const fixture=await manualModels(page),other=await context.newPage();await manualModels(other,fixture.state);
  await page.goto('/models');await other.goto('/models');
  const first=await fill(page,'first-model'),second=await fill(other,'retained-model','anthropic');
  await first.getByRole('button',{name:'保存并钉选模型',exact:true}).click();
  await expect(first.getByRole('status')).toContainText('已确认钉选');
  const save=second.getByRole('button',{name:'保存并钉选模型',exact:true});await save.click();
  await expect(second.getByRole('status')).toContainText('stale_revision');
  await expect(second).toContainText('编辑基线 revision 0');
  fixture.state.readHandler=route=>route.abort();
  await second.getByRole('button',{name:'核对手动钉选结果',exact:true}).click();
  await expect(second.getByRole('status')).toContainText('无法安全采用');
  await expect(second.getByRole('button',{name:'基于当前版本继续编辑',exact:true})).toBeDisabled();
  await expect(second.getByRole('textbox',{name:'模型 ID',exact:true})).toHaveValue('retained-model');
  fixture.state.readHandler=null;await second.getByRole('button',{name:'核对手动钉选结果',exact:true}).click();
  await second.getByRole('button',{name:'基于当前版本继续编辑',exact:true}).click();await save.click();
  await expect(second.getByRole('status')).toContainText('已确认钉选');
  expect(fixture.state.posts.map(p=>p.expected_revision)).toEqual([0,0,1]);await other.close();
});

test('a removed active endpoint is not silently replaced by another with the same name',async({page})=>{
  const fixture=await manualModels(page);await page.goto('/models');const form=await fill(page);
  const old=fixture.state.view.endpoints.find(e=>e.endpoint_id==='custom-unconfigured');
  fixture.state.view.endpoints=fixture.state.view.endpoints.filter(e=>e!==old).concat({...old,endpoint_id:'custom-replacement'});
  fixture.state.view.revision++;
  await page.getByRole('button',{name:'核对当前模型设置',exact:true}).click();
  await expect(form.getByRole('combobox',{name:'模型端点',exact:true})).toHaveValue('custom-unconfigured');
  await expect(form.getByRole('textbox',{name:'模型 ID',exact:true})).toHaveValue('opaque-model:Case/1');
  await expect(form).toContainText('已不在活动集合');
  await expect(form.getByRole('button',{name:'保存并钉选模型',exact:true})).toBeDisabled();
  expect(fixture.state.posts).toEqual([]);
});

for(const failure of [
  {code:'settings_conflict',cause:'external_change',save_state:'not_saved'},
  {code:'settings_write_failed',save_state:'unknown'},
])test(`${failure.cause || failure.save_state} cannot be cleared by a same-instance read`,async({page})=>{
  const fixture=await manualModels(page);fixture.state.writeHandler=(route,result,{send})=>send(route,failure,503);
  await page.goto('/models');const form=await fill(page);
  await form.getByRole('button',{name:'保存并钉选模型',exact:true}).click();
  await expect(form.getByRole('status')).toContainText(failure.code);
  await expect(form.getByRole('status')).toBeFocused();
  await form.getByRole('button',{name:'核对手动钉选结果',exact:true}).click();
  await expect(form.getByRole('button',{name:'基于当前版本继续编辑',exact:true})).toBeDisabled();
  await expect(form.getByRole('button',{name:'保存并钉选模型',exact:true})).toBeDisabled();
  await expect(form.getByRole('textbox',{name:'模型 ID',exact:true})).toHaveValue('opaque-model:Case/1');
  expect(fixture.state.posts).toHaveLength(1);
});

test('a new Host retires a late old-instance read and keeps the manual draft',async({page})=>{
  const server=await memoryServer();let release=()=>{};
  try {
    const fixture=await manualModels(page,null,server.origin);await page.goto(server.origin+'/models');
    const form=await fill(page,'instance-draft');fixture.state.writeHandler=route=>route.abort();
    await form.getByRole('button',{name:'保存并钉选模型',exact:true}).click();
    await expect(form.getByRole('status')).toContainText('结果未确认');
    let arrive;const arrived=new Promise(resolve=>arrive=resolve),held=new Promise(resolve=>release=resolve),old=fixture.snapshot();
    fixture.state.readHandler=async(route,{send})=>{arrive();await held;await send(route,old);};
    await form.getByRole('button',{name:'核对手动钉选结果',exact:true}).click();await arrived;
    fixture.state.readHandler=route=>route.abort();await server.restart();
    fixture.state.view.process_instance_id=(await (await page.request.get(server.origin+'/api/entry')).json()).instance_id;
    await expect(form.getByRole('status')).toContainText('实例已变更');release();
    await expect(form.getByRole('button',{name:'基于当前版本继续编辑',exact:true})).toBeDisabled();
    fixture.state.readHandler=null;await form.getByRole('button',{name:'核对手动钉选结果',exact:true}).click();
    await expect(form.getByRole('button',{name:'基于当前版本继续编辑',exact:true})).toBeEnabled();
    await expect(form.getByRole('textbox',{name:'模型 ID',exact:true})).toHaveValue('instance-draft');
    expect(fixture.state.posts).toHaveLength(1);
  } finally {release();await server.close();}
});
