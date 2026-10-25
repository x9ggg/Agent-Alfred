import {test, expect} from '@playwright/test';
import {memoryServer} from './memory-server.js';

async function fill(page, name='自定义离线端点') {
  const form=page.getByRole('region',{name:'新建自定义端点'});
  await form.getByRole('textbox',{name:'端点显示名',exact:true}).fill(name);
  await form.getByRole('textbox',{name:'Base URL',exact:true}).fill('https://models.example/v1');
  await form.getByRole('combobox',{name:'认证方式',exact:true}).selectOption('none');
  return form;
}

test('create form saves only active branches and a restart retains stable identity',async({page},testInfo)=>{
  const server=await memoryServer();
  try {
    await page.goto(server.origin+'/connections');
    const form=await fill(page);
    await form.getByRole('combobox',{name:'认证方式',exact:true}).selectOption('environment');
    await form.getByRole('textbox',{name:'密钥环境变量',exact:true}).fill('IGNORED_HIDDEN_KEY');
    await form.getByRole('combobox',{name:'认证方式',exact:true}).selectOption('none');
    await form.getByRole('combobox',{name:'Base URL 来源',exact:true}).selectOption('environment');
    await form.getByRole('textbox',{name:'地址环境变量',exact:true}).fill('MISSING_MODEL_ADDRESS');
    const request=page.waitForRequest(req=>req.method()==='POST' && new URL(req.url()).pathname==='/api/connections/endpoints');
    const response=page.waitForResponse(res=>res.request().method()==='POST' && new URL(res.url()).pathname==='/api/connections/endpoints');
    await form.getByRole('button',{name:'保存新端点',exact:true}).focus();
    await page.keyboard.press('Enter');
    const submitted=(await request).postDataJSON();
    expect(submitted.definition).toEqual({display_name:'自定义离线端点',base_url_source:{mode:'environment',variable:'MISSING_MODEL_ADDRESS'},authentication:{mode:'none'},catalog_kind:'disabled'});
    const saved=await (await response).json();
    const row=page.locator(`[data-endpoint="${saved.endpoint_id}"]`);
    await expect(form.getByRole('status')).toContainText('已确认保存');
    await expect(form.getByRole('status')).toBeFocused();
    await expect(row).toContainText('自定义端点');
    await expect(row).toContainText('无需密钥');
    await expect(row).toContainText('目录：未启用');
    await expect(row).toContainText('base_url_missing');
    await expect(page.locator('[data-endpoint="openai"]')).toContainText('内置端点 · 只读');
    for(const [width,height] of [[1440,900],[1280,800],[390,844],[320,800]]) {
      await page.setViewportSize({width,height});
      await form.scrollIntoViewIfNeeded();
      await expect(form.getByRole('textbox',{name:'端点显示名',exact:true})).toBeVisible();
      expect(await page.evaluate(()=>document.documentElement.scrollWidth<=window.innerWidth)).toBe(true);
      const path=testInfo.outputPath(`endpoint-create-${width}x${height}.png`);
      await page.screenshot({path,fullPage:true});
      await testInfo.attach(`endpoint-create-${width}`,{path,contentType:'image/png'});
    }
    await server.restart();
    await page.reload();
    await expect(row).toContainText('自定义离线端点');
    await expect(row.locator('[data-dimension="connection"]')).toContainText('未配置');
    const current=await (await page.request.get(server.origin+'/api/connections')).json();
    const restored=current.endpoints.find(endpoint=>endpoint.endpoint_id===saved.endpoint_id);
    expect(restored.endpoint_revision).toBe(1);
    expect(restored.definition).toEqual(submitted.definition);
    expect(current.settings_revision).toBe(saved.settings_revision);
  } finally {await server.close();}
});

test('lost successful create followed by deletion reconciles the same deleted receipt',async({page})=>{
  const server=await memoryServer();
  const submissions=[];
  let identity;
  try {
    await page.goto(server.origin+'/connections');
    const form=await fill(page,'丢响应后删除的端点');
    const {csrf_token}=await(await page.request.get(server.origin+'/api/entry')).json();
    const headers={'x-agent-alfred-csrf':csrf_token};
    await page.route('**/api/connections/endpoints',async route=>{
      if(route.request().method()!=='POST')return route.continue();
      submissions.push(route.request().postDataJSON());
      const saved=await(await route.fetch()).json();
      identity=saved.endpoint_id;
      const removed=await page.request.post(server.origin+'/api/connections/endpoints',{
        headers,data:{op:'delete',endpoint_id:identity,expected_revision:saved.settings_revision},
      });
      expect(removed.status()).toBe(200);
      await route.abort('failed');
    });
    await form.getByRole('button',{name:'保存新端点',exact:true}).click();
    await expect(form.getByRole('status')).toContainText('该端点现已删除');
    expect(submissions).toHaveLength(1);
    const receiptURL=server.origin+'/api/connections/endpoints?'+new URLSearchParams({request_id:submissions[0].request_id});
    const receipt=await(await page.request.get(receiptURL)).json();
    expect(receipt).toMatchObject({status:'deleted',endpoint_id:identity,request_id:submissions[0].request_id});
    const replay=await page.request.post(server.origin+'/api/connections/endpoints',{headers,data:submissions[0]});
    expect(replay.status()).toBe(410);
    await page.getByRole('navigation',{name:'主导航'}).getByRole('link',{name:'模型',exact:true}).click();
    await page.getByRole('navigation',{name:'主导航'}).getByRole('link',{name:'连接',exact:true}).click();
    expect(submissions).toHaveLength(1);
    await expect(page.locator(`[data-endpoint="${identity}"]`)).toHaveCount(0);
    expect((await(await page.request.get(receiptURL)).json()).status).toBe('deleted');
  } finally {await server.close();}
});

for(const receipt of ['not_found','unavailable']) {
  test(`lost response with ${receipt} receipt preserves original request across reentry`,async({page})=>{
    const server=await memoryServer();
    try {
      await page.goto(server.origin+'/connections');
      const form=await fill(page,'响应未知端点');
      const posts=[];
      await page.route('**/api/connections/endpoints',async route=>{
        if(route.request().method()!=='POST')return route.continue();
        posts.push(route.request().postDataJSON());
        const response=await route.fetch();
        if(posts.length===1)return route.abort('failed');
        await route.fulfill({response});
      });
      await page.route('**/api/connections/endpoints?*',async route=>{
        const view=await (await page.request.get(server.origin+'/api/connections')).json();
        const request_id=new URL(route.request().url()).searchParams.get('request_id');
        await route.fulfill({status:receipt==='unavailable'?503:200,contentType:'application/json',body:JSON.stringify(receipt==='unavailable'?{code:'create_receipt_unavailable'}:{status:'not_found',endpoint_id:null,request_id,process_instance_id:view.process_instance_id,settings_revision:view.settings_revision})});
      });
      await form.getByRole('button',{name:'保存新端点',exact:true}).click();
      await expect(form.getByRole('status')).toContainText(receipt==='unavailable'?'暂时无法核对':'不能证明原请求未执行');
      const firstView=await (await page.request.get(server.origin+'/api/connections')).json();
      const identity=firstView.endpoints.find(endpoint=>endpoint.origin==='custom').endpoint_id;
      expect(posts).toHaveLength(1);
      await page.evaluate(()=>window.dispatchEvent(new Event('focus')));
      await page.getByRole('navigation',{name:'主导航'}).getByRole('link',{name:'模型',exact:true}).click();
      await page.getByRole('navigation',{name:'主导航'}).getByRole('link',{name:'连接',exact:true}).click();
      await expect(form.getByRole('status')).toContainText(receipt==='unavailable'?'暂时无法核对':'不能证明原请求未执行');
      expect(posts).toHaveLength(1);
      await expect(form).toContainText(posts[0].request_id);
      await form.getByRole('button',{name:'重试同一次创建',exact:true}).click();
      await expect(form.getByRole('status')).toContainText('已确认保存');
      expect(posts).toHaveLength(2);
      expect(posts[1]).toEqual(posts[0]);
      const after=await (await page.request.get(server.origin+'/api/connections')).json();
      expect(after.settings_revision).toBe(firstView.settings_revision);
      expect(after.endpoints.filter(endpoint=>endpoint.origin==='custom').map(endpoint=>endpoint.endpoint_id)).toEqual([identity]);
    } finally {await server.close();}
  });
}

test('persistence uncertainty blocks retries until a restarted instance is read',async({page})=>{
  const server=await memoryServer();
  try {
    await page.goto(server.origin+'/connections');
    const form=await fill(page,'持久化未知的原请求');
    const posts=[];
    await page.route('**/api/connections/endpoints',async route=>{
      posts.push(route.request().postDataJSON());
      if(posts.length===1)return route.fulfill({status:503,contentType:'application/json',body:JSON.stringify({code:'settings_write_failed',save_state:'unknown',application_state:'unknown'})});
      await route.continue();
    });
    await form.getByRole('button',{name:'保存新端点',exact:true}).click();
    await expect(form.getByRole('button',{name:'重试同一次创建',exact:true})).toBeDisabled();
    await form.getByRole('button',{name:'核对创建结果',exact:true}).click();
    await expect(form.getByRole('status')).toContainText('不能证明原请求未执行');
    await expect(form.getByRole('button',{name:'重试同一次创建',exact:true})).toBeDisabled();
    await server.restart();
    await page.reload();
    await expect(form.getByRole('status')).toContainText('不能证明原请求未执行');
    await expect(form.getByRole('button',{name:'重试同一次创建',exact:true})).toBeEnabled();
    await form.getByRole('button',{name:'重试同一次创建',exact:true}).click();
    await expect(form.getByRole('status')).toContainText('已确认保存');
    expect(posts).toHaveLength(2);expect(posts[1]).toEqual(posts[0]);
  } finally {await server.close();}
});

test('a late creation receipt keeps new edits and the leave guard returns keyboard focus',async({page})=>{
  const server=await memoryServer();
  let release;
  const held=new Promise(resolve=>{release=resolve;});
  try {
    await page.setViewportSize({width:390,height:844});
    await page.goto(server.origin+'/connections');
    const form=await fill(page,'已冻结名称');
    let arrived;
    const received=new Promise(resolve=>{arrived=resolve;});
    await page.route('**/api/connections/endpoints',async route=>{
      const response=await route.fetch();arrived();await held;await route.fulfill({response});
    });
    await form.getByRole('button',{name:'保存新端点',exact:true}).click();await received;
    const name=form.getByRole('textbox',{name:'端点显示名',exact:true});
    await name.fill('迟到响应之后的新草稿');
    release();
    await expect(form.getByRole('status')).toContainText('还有新编辑');
    await expect(name).toHaveValue('迟到响应之后的新草稿');
    await expect(name).toBeFocused();
    await name.focus();await page.keyboard.press('Tab');
    await expect(form.getByRole('combobox',{name:'Base URL 来源',exact:true})).toBeFocused();
    await page.getByRole('button',{name:'打开导航',exact:true}).first().click();
    await page.getByRole('navigation',{name:'主导航'}).getByRole('link',{name:'模型',exact:true}).click();
    const dialog=page.getByRole('dialog',{name:'离开当前页面？'});
    await expect(dialog).toBeVisible();
    await dialog.getByRole('button',{name:'留在此页',exact:true}).click();
    await expect(page.getByRole('navigation',{name:'主导航'}).getByRole('link',{name:'模型',exact:true})).toBeFocused();
    await page.getByRole('button',{name:'关闭导航',exact:true}).click();
    await expect(name).toHaveValue('迟到响应之后的新草稿');
    await expect(page).toHaveURL(server.origin+'/connections');
  } finally {release?.();await server.close();}
});

test('two tab conflict and failed comparison preserve the draft until a fresh explicit comparison',async({page,context})=>{
  const server=await memoryServer();
  const other=await context.newPage();
  try {
    await page.goto(server.origin+'/connections');
    const stale=await (await page.request.get(server.origin+'/api/connections')).json();
    let readMode='stale';
    await other.route('**/api/connections',async route=>{
      if(readMode==='current')return route.continue();
      await route.fulfill({status:readMode==='failure'?503:200,contentType:'application/json',body:JSON.stringify(readMode==='failure'?{code:'connections_unavailable'}:stale)});
    });
    await other.goto(server.origin+'/connections');
    const first=await fill(page,'另一标签页写入');
    const second=await fill(other,'保留的冲突草稿');
    await first.getByRole('button',{name:'保存新端点',exact:true}).click();
    await expect(first.getByRole('status')).toContainText('已确认保存');
    const posts=[];
    await other.route('**/api/connections/endpoints',async route=>{posts.push(route.request().postDataJSON());await route.continue();});
    await second.getByRole('button',{name:'保存新端点',exact:true}).click();
    await expect(second.getByRole('status')).toContainText('版本冲突');
    await expect(second.getByRole('button',{name:'重试同一次创建',exact:true})).toBeDisabled();
    readMode='failure';
    await second.getByRole('button',{name:'核对当前版本并保留草稿',exact:true}).click();
    await expect(second.getByRole('status')).toContainText('无法安全采用');
    await expect(second.getByRole('textbox',{name:'端点显示名',exact:true})).toHaveValue('保留的冲突草稿');
    await expect(second.getByRole('button',{name:'重试同一次创建',exact:true})).toBeDisabled();
    readMode='current';
    await second.getByRole('button',{name:'核对当前版本并保留草稿',exact:true}).click();
    await expect(second.getByRole('button',{name:'重试同一次创建',exact:true})).toBeEnabled();
    await second.getByRole('button',{name:'重试同一次创建',exact:true}).click();
    await expect(second.getByRole('status')).toContainText('已确认保存');
    expect(posts).toHaveLength(2);expect(posts[1].request_id).toBe(posts[0].request_id);
    expect(posts[1].definition).toEqual(posts[0].definition);
    expect(posts[1].expected_revision).toBe(stale.settings_revision+1);
  } finally {await other.close();await server.close();}
});
