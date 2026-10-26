import {test, expect} from '@playwright/test';
import {memoryServer} from './memory-server.js';

const definition = {
  display_name:'编辑前的端点',
  base_url_source:{mode:'literal',url:'https://first.example/v1'},
  authentication:{mode:'none'},catalog_kind:'disabled',
};

async function setup(page, server) {
  const {csrf_token}=await (await page.request.get(server.origin+'/api/entry')).json();
  const response=await page.request.post(server.origin+'/api/connections/endpoints',{headers:{'x-agent-alfred-csrf':csrf_token},data:{op:'create',request_id:'edit-target',expected_revision:0,definition}});
  const saved=await response.json();
  await page.goto(server.origin+'/connections');
  const row=page.locator(`[data-endpoint="${saved.endpoint_id}"]`);
  await row.getByRole('button',{name:'编辑端点',exact:true}).click();
  return {row, endpoint_id:saved.endpoint_id, form:page.getByRole('region',{name:'编辑自定义端点',exact:true})};
}

test('editing submits the full active branches and preserves identity and keyboard focus',async({page},testInfo)=>{
  const server=await memoryServer();
  try {
    const {row,form,endpoint_id}=await setup(page,server);
    await expect(form.getByRole('textbox',{name:'端点显示名',exact:true})).toBeFocused();
    await form.getByRole('textbox',{name:'端点显示名',exact:true}).fill('编辑后的端点');
    await form.getByRole('combobox',{name:'认证方式',exact:true}).selectOption('environment');
    await form.getByRole('textbox',{name:'密钥环境变量',exact:true}).fill('UNUSED_OLD_KEY');
    await form.getByRole('combobox',{name:'认证方式',exact:true}).selectOption('none');
    await form.getByRole('combobox',{name:'Base URL 来源',exact:true}).selectOption('environment');
    await form.getByRole('textbox',{name:'地址环境变量',exact:true}).fill('NEW_ADDRESS');
    const request=page.waitForRequest(req=>req.method()==='POST'&&new URL(req.url()).pathname==='/api/connections/endpoints');
    await form.getByRole('button',{name:'保存端点修改',exact:true}).focus();
    await page.keyboard.press('Enter');
    expect((await request).postDataJSON()).toEqual({op:'update',endpoint_id,expected_revision:1,definition:{display_name:'编辑后的端点',base_url_source:{mode:'environment',variable:'NEW_ADDRESS'},authentication:{mode:'none'},catalog_kind:'disabled'}});
    await expect(form.getByRole('status')).toContainText('已确认保存');
    await expect(form.getByRole('status')).toBeFocused();
    await expect(row).toContainText('编辑后的端点');
    await expect(row).toContainText('定义版本：2');
    await expect(row).toContainText('base_url_missing');
    for(const [width,height] of [[1440,900],[1280,800],[390,844],[320,800]]) {
      await page.setViewportSize({width,height});
      await form.scrollIntoViewIfNeeded();
      expect(await page.evaluate(()=>document.documentElement.scrollWidth<=window.innerWidth)).toBe(true);
      const path=testInfo.outputPath(`endpoint-edit-${width}x${height}.png`);
      await page.screenshot({path,fullPage:true});
      await testInfo.attach(`endpoint-edit-${width}`,{path,contentType:'image/png'});
    }
  } finally {await server.close();}
});

test('lost update response is reconciled by target and exact revisions without a second save',async({page})=>{
  const server=await memoryServer();
  try {
    const {form,endpoint_id}=await setup(page,server);
    const posts=[];
    await page.route('**/api/connections/endpoints',async route=>{
      if(route.request().method()!=='POST')return route.continue();
      posts.push(route.request().postDataJSON());await route.fetch();await route.abort('failed');
    });
    await form.getByRole('textbox',{name:'端点显示名',exact:true}).fill('响应丢失后仍已保存');
    await form.getByRole('button',{name:'保存端点修改',exact:true}).click();
    await expect(form.getByRole('status')).toContainText('已确认保存');
    await expect(form.getByRole('button',{name:'重试冻结的修改',exact:true})).toBeHidden();
    await page.evaluate(()=>window.dispatchEvent(new Event('focus')));
    const current=await (await page.request.get(server.origin+'/api/connections')).json();
    expect(current.settings_revision).toBe(2);
    expect(current.endpoints.find(row=>row.endpoint_id===endpoint_id).endpoint_revision).toBe(2);
    expect(posts).toHaveLength(1);
  } finally {await server.close();}
});

test('two tab conflicts require a fresh applicable comparison and retain the frozen draft',async({page,context})=>{
  const server=await memoryServer();
  const other=await context.newPage();
  try {
    const {form,endpoint_id}=await setup(page,server);
    const old=await (await page.request.get(server.origin+'/api/connections')).json();
    let mode='current';
    await other.route('**/api/connections',async route=>{
      if(mode==='current')return route.continue();
      await route.fulfill({status:mode==='failure'?503:200,contentType:'application/json',body:JSON.stringify(mode==='failure'?{code:'connections_unavailable'}:old)});
    });
    await other.goto(server.origin+'/connections');
    await other.locator(`[data-endpoint="${endpoint_id}"]`).getByRole('button',{name:'编辑端点',exact:true}).click();
    const draft=other.getByRole('region',{name:'编辑自定义端点',exact:true});
    await draft.getByRole('textbox',{name:'端点显示名',exact:true}).fill('保留的冻结修改');
    await form.getByRole('textbox',{name:'端点显示名',exact:true}).fill('另一标签页已保存');
    await form.getByRole('textbox',{name:'Base URL',exact:true}).fill('https://second.invalid/v1');
    await form.getByRole('button',{name:'保存端点修改',exact:true}).click();
    await expect(form.getByRole('status')).toContainText('已确认保存');
    await other.evaluate(()=>window.dispatchEvent(new Event('focus')));
    await expect(draft).toContainText('当前设置版本 2');
    await expect(draft.getByRole('textbox',{name:'Base URL',exact:true})).toHaveValue('https://first.example/v1');
    await other.reload();
    await expect(draft.getByRole('textbox',{name:'端点显示名',exact:true})).toHaveValue('保留的冻结修改');
    const posts=[];
    await other.route('**/api/connections/endpoints',async route=>{posts.push(route.request().postDataJSON());await route.continue();});
    await draft.getByRole('button',{name:'保存端点修改',exact:true}).click();
    await expect(draft.getByRole('status')).toContainText('版本冲突');
    expect(posts[0].expected_revision).toBe(1);
    const retained=await(await page.request.get(server.origin+'/api/connections')).json();
    expect(retained.settings_revision).toBe(2);
    expect(retained.endpoints.find(row=>row.endpoint_id===endpoint_id).definition.base_url_source.url).toBe('https://second.invalid/v1');
    mode='stale';
    await draft.getByRole('button',{name:'核对当前版本并保留草稿',exact:true}).click();
    await expect(draft.getByRole('button',{name:'重试冻结的修改',exact:true})).toBeDisabled();
    mode='failure';
    await draft.getByRole('button',{name:'核对当前版本并保留草稿',exact:true}).click();
    await expect(draft.getByRole('status')).toContainText('无法安全采用');
    await expect(draft.getByRole('textbox',{name:'端点显示名',exact:true})).toHaveValue('保留的冻结修改');
    await expect(draft.getByRole('button',{name:'重试冻结的修改',exact:true})).toBeDisabled();
    mode='current';
    await draft.getByRole('button',{name:'核对当前版本并保留草稿',exact:true}).click();
    await expect(draft.getByRole('button',{name:'重试冻结的修改',exact:true})).toBeEnabled();
    await form.getByRole('button',{name:'采用当前版本并继续编辑',exact:true}).click();
    await form.getByRole('textbox',{name:'Base URL',exact:true}).fill('https://third.invalid/v1');
    await form.getByRole('button',{name:'保存端点修改',exact:true}).click();
    await expect(form.getByRole('status')).toContainText('已确认保存');
    await other.evaluate(()=>window.dispatchEvent(new Event('focus')));
    await expect(draft).toContainText('当前设置版本 3');
    await draft.getByRole('button',{name:'重试冻结的修改',exact:true}).click();
    await expect(draft.getByRole('status')).toContainText('版本冲突');
    expect(posts[1].expected_revision).toBe(2);
    await draft.getByRole('button',{name:'核对当前版本并保留草稿',exact:true}).click();
    await expect(draft.getByRole('button',{name:'重试冻结的修改',exact:true})).toBeEnabled();
    await draft.getByRole('button',{name:'重试冻结的修改',exact:true}).click();
    await expect(draft.getByRole('status')).toContainText('已确认保存');
    expect(posts).toHaveLength(3);
    expect(posts[1].definition).toEqual(posts[0].definition);
    expect(posts[2].definition).toEqual(posts[0].definition);
    expect(posts[2].expected_revision).toBe(3);
    await expect(draft.getByRole('textbox',{name:'端点显示名',exact:true})).toHaveValue('保留的冻结修改');
  } finally {await other.close();await server.close();}
});

for(const missing of ['settings baseline','process identity','current process'])test(`a restored edit without its ${missing} requires explicit comparison and adoption`,async({page},testInfo)=>{
  const server=await memoryServer();
  try {
    const {form}=await setup(page,server);
    await form.getByRole('textbox',{name:'端点显示名',exact:true}).fill('旧版本保留草稿');
    if(missing==='current process')await server.restart();
    else await page.addInitScript(missing=>{
      const key='alfred.endpoint-edit.v1',saved=JSON.parse(sessionStorage.getItem(key));
      if(missing==='settings baseline'){saved.version=1;delete saved.baselineRevision;}
      else delete saved.instance;
      sessionStorage.setItem(key,JSON.stringify(saved));
    },missing);
    await page.reload();
    await expect(form.getByRole('textbox',{name:'端点显示名',exact:true})).toHaveValue('旧版本保留草稿');
    const save=form.getByRole('button',{name:'保存端点修改',exact:true});
    await expect(save).toBeDisabled();
    if(missing==='settings baseline')for(const [width,height] of [[1440,900],[320,800]]){
      await page.setViewportSize({width,height});await form.scrollIntoViewIfNeeded();
      const path=testInfo.outputPath(`edit-legacy-baseline-${width}x${height}.png`);
      await page.screenshot({path,fullPage:true});await testInfo.attach(`edit-legacy-${width}`,{path,contentType:'image/png'});
    }
    await form.getByRole('button',{name:'核对当前版本并保留草稿',exact:true}).focus();
    await page.keyboard.press('Enter');
    const adopt=form.getByRole('button',{name:'采用当前版本并继续编辑',exact:true});
    await expect(adopt).toBeEnabled();await expect(save).toBeDisabled();
    await adopt.focus();await page.keyboard.press('Enter');await expect(save).toBeEnabled();
    await save.focus();await page.keyboard.press('Enter');await expect(form.getByRole('status')).toContainText('已确认保存');
    await expect(form.getByRole('status')).toBeFocused();
    await expect(form.getByRole('textbox',{name:'端点显示名',exact:true})).toHaveValue('旧版本保留草稿');
  } finally {await server.close();}
});

test('late success preserves newer draft, and leave protection retains keyboard focus',async({page})=>{
  const server=await memoryServer();
  let release;
  const held=new Promise(resolve=>{release=resolve;});
  try {
    const {form}=await setup(page,server);
    let arrived;
    const received=new Promise(resolve=>{arrived=resolve;});
    await page.route('**/api/connections/endpoints',async route=>{
      const response=await route.fetch();arrived();await held;await route.fulfill({response});
    });
    const name=form.getByRole('textbox',{name:'端点显示名',exact:true});
    await name.fill('已冻结名称');
    await form.getByRole('button',{name:'保存端点修改',exact:true}).click();await received;
    await name.fill('迟到期间的新编辑');release();
    await expect(form.getByRole('status')).toContainText('还有新编辑');
    await expect(name).toHaveValue('迟到期间的新编辑');
    await expect(name).toBeFocused();
    await name.focus();await page.keyboard.press('Tab');
    await expect(form.getByRole('combobox',{name:'Base URL 来源',exact:true})).toBeFocused();
    const link=page.getByRole('navigation',{name:'主导航'}).getByRole('link',{name:'模型',exact:true});
    await link.click();
    const guard=page.getByRole('dialog',{name:'离开当前页面？'});
    await expect(guard).toBeVisible();
    await guard.getByRole('button',{name:'留在此页',exact:true}).click();
    await expect(link).toBeFocused();
    await expect(name).toHaveValue('迟到期间的新编辑');
  } finally {release?.();await server.close();}
});

test('unknown edit and failed read survive navigation and instance change without automatic repost',async({page})=>{
  const server=await memoryServer();
  try {
    const {form}=await setup(page,server);
    let failRead=false;
    const posts=[];
    await page.route('**/api/connections',async route=>{
      if(failRead)return route.fulfill({status:503,contentType:'application/json',body:'{"code":"connections_unavailable"}'});
      return route.continue();
    });
    await page.route('**/api/connections/endpoints',async route=>{
      posts.push(route.request().postDataJSON());await route.fetch();failRead=true;await route.abort('failed');
    });
    await form.getByRole('textbox',{name:'端点显示名',exact:true}).fill('原冻结修改');
    await form.getByRole('button',{name:'保存端点修改',exact:true}).click();
    await expect(form.getByRole('status')).toContainText('无法安全采用');
    await page.getByRole('navigation',{name:'主导航'}).getByRole('link',{name:'模型',exact:true}).click();
    await page.getByRole('navigation',{name:'主导航'}).getByRole('link',{name:'连接',exact:true}).click();
    await expect(form.getByRole('textbox',{name:'端点显示名',exact:true})).toHaveValue('原冻结修改');
    await expect(form.getByRole('button',{name:'重试冻结的修改',exact:true})).toBeDisabled();
    await page.evaluate(()=>window.dispatchEvent(new Event('focus')));
    await server.restart();failRead=false;await page.reload();
    await expect(form.getByRole('status')).toContainText('已确认保存');
    expect(posts).toHaveLength(1);
  } finally {await server.close();}
});

test('a deleted target is checked by its tombstone and never receives an automatic edit retry',async({page})=>{
  const server=await memoryServer();
  try {
    const {form,endpoint_id}=await setup(page,server);
    let failRead=false;
    const edits=[];
    await page.route('**/api/connections',async route=>{
      if(failRead)return route.fulfill({status:503,contentType:'application/json',body:'{"code":"connections_unavailable"}'});
      return route.continue();
    });
    await page.route('**/api/connections/endpoints',async route=>{
      if(route.request().postDataJSON()?.op!=='update')return route.continue();
      edits.push(route.request().postDataJSON());await route.fetch();failRead=true;await route.abort('failed');
    });
    await form.getByRole('textbox',{name:'端点显示名',exact:true}).fill('先编辑后被删除');
    await form.getByRole('button',{name:'保存端点修改',exact:true}).click();
    await expect(form.getByRole('status')).toContainText('无法安全采用');
    const {csrf_token}=await (await page.request.get(server.origin+'/api/entry')).json();
    const removed=await page.request.post(server.origin+'/api/connections/endpoints',{headers:{'x-agent-alfred-csrf':csrf_token},data:{op:'delete',endpoint_id,expected_revision:2}});
    expect(removed.status()).toBe(200);
    failRead=false;
    await form.getByRole('button',{name:'核对当前版本并保留草稿',exact:true}).click();
    await expect(form.getByRole('status')).toContainText('墓碑已确认');
    await expect(form.getByRole('button',{name:'重试冻结的修改',exact:true})).toBeHidden();
    expect(edits).toHaveLength(1);
    await form.getByRole('button',{name:'放弃草稿并关闭编辑',exact:true}).click();
    await expect(form).toBeHidden();
  } finally {await server.close();}
});
