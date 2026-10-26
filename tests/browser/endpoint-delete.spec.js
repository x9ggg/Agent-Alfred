import {test,expect} from '@playwright/test';
import {memoryServer} from './memory-server.js';

async function create(page,origin,request_id='delete-fixture') {
  const {csrf_token}=await (await page.request.get(origin+'/api/entry')).json();
  const view=await (await page.request.get(origin+'/api/connections')).json();
  const response=await page.request.post(origin+'/api/connections/endpoints',{
    headers:{'x-agent-alfred-csrf':csrf_token},
    data:{op:'create',expected_revision:view.settings_revision,request_id,definition:{display_name:'同名离线端点',base_url_source:{mode:'literal',url:'https://offline.example/v1'},authentication:{mode:'none'},catalog_kind:'disabled'}},
  });
  expect(response.status()).toBe(200);
  return response.json();
}
async function open(page,identity) {
  await page.locator(`[data-endpoint="${identity}"]`).getByRole('button',{name:'删除端点',exact:true}).click();
  const panel=page.getByRole('region',{name:'删除自定义端点',exact:true});
  await expect(panel.getByRole('heading')).toBeFocused();
  await panel.getByRole('button',{name:'核对删除影响',exact:true}).click();
  await expect(panel.getByRole('checkbox')).toBeEnabled();
  return panel;
}

for(const intent of ['keyboard_submit','new_draft','new_draft_then_blur']) {
  test(`delayed delete respects ${intent} focus intent without another write`,async({page})=>{
    const server=await memoryServer();
    let release;
    const held=new Promise(resolve=>{release=resolve;});
    try {
      const saved=await create(page,server.origin);
      await page.goto(server.origin+'/connections');
      const panel=await open(page,saved.endpoint_id);
      let writes=0,arrived;
      const received=new Promise(resolve=>{arrived=resolve;});
      await page.route('**/api/connections/endpoints',async route=>{
        if(route.request().method()!=='POST')return route.continue();
        writes++;const response=await route.fetch();arrived();await held;await route.fulfill({response});
      });
      await panel.getByRole('checkbox').check();
      await panel.getByRole('button',{name:'确认删除端点',exact:true}).focus();
      await page.keyboard.press('Enter');await received;
      const draft=page.getByRole('region',{name:'新建自定义端点',exact:true}).getByRole('textbox',{name:'端点显示名',exact:true});
      if(intent!=='keyboard_submit') {
        await draft.fill('删除在途时的新草稿');
        if(intent==='new_draft_then_blur')await draft.evaluate(input=>input.blur());
      }
      release();
      const fact=panel.getByRole('status');
      await expect(fact).toContainText('已确认删除');
      if(intent==='keyboard_submit')await expect(fact).toBeFocused();
      else {
        await expect(draft).toHaveValue('删除在途时的新草稿');
        if(intent==='new_draft_then_blur')await expect(page.locator('body')).toBeFocused();
        else {
          await expect(draft).toBeFocused();
          await page.keyboard.type('继续输入');
          await expect(draft).toHaveValue('删除在途时的新草稿继续输入');
        }
      }
      expect(writes).toBe(1);
    } finally {release?.();await server.close();}
  });
}

test('lost delete response reconciles the exact tombstone without another write or recreating a namesake',async({page})=>{
  const server=await memoryServer();
  try {
    const saved=await create(page,server.origin);
    await page.goto(server.origin+'/connections');
    const panel=await open(page,saved.endpoint_id);
    let writes=0;
    await page.route('**/api/connections/endpoints',async route=>{
      if(route.request().method()!=='POST')return route.continue();
      writes++;await route.fetch();await route.abort('failed');
    });
    await panel.getByRole('checkbox').check();
    await panel.getByRole('button',{name:'确认删除端点',exact:true}).click();
    await expect(panel.getByRole('status')).toContainText('墓碑已确认删除');
    const next=await create(page,server.origin,'new-name');
    expect(next.endpoint_id).not.toBe(saved.endpoint_id);
    await page.evaluate(()=>window.dispatchEvent(new Event('focus')));
    await page.getByRole('navigation',{name:'主导航'}).getByRole('link',{name:'模型',exact:true}).click();
    await page.getByRole('navigation',{name:'主导航'}).getByRole('link',{name:'连接',exact:true}).click();
    await expect(panel.getByRole('status')).toContainText('墓碑已确认删除');
    await expect(page.locator(`[data-endpoint="${next.endpoint_id}"]`)).toContainText('同名离线端点');
    expect(writes).toBe(1);
  } finally {await server.close();}
});

for(const result of ['not_found','unavailable','active','different_identity','different_instance']) {
  test(`unknown delete with ${result} target read preserves identity across reentry and never resubmits`,async({page})=>{
    const server=await memoryServer();
    try {
      const saved=await create(page,server.origin);
      await page.goto(server.origin+'/connections');
      const panel=await open(page,saved.endpoint_id);
      let writes=0;
      await page.route('**/api/connections/endpoints',async route=>{
        if(route.request().method()!=='POST')return route.continue();
        writes++;await route.fetch();await route.abort('failed');
      });
      await page.route('**/api/connections/endpoints?*',async route=>{
        const view=await (await page.request.get(server.origin+'/api/connections')).json();
        await route.fulfill({status:result==='unavailable'?503:200,contentType:'application/json',body:JSON.stringify(result==='unavailable'?{code:'endpoint_identity_unavailable'}:{status:result.startsWith('different_')?'deleted':result,endpoint_id:result==='different_identity'?'custom-'+'0'.repeat(32):saved.endpoint_id,endpoint_revision:1,settings_revision:view.settings_revision,process_instance_id:result==='different_instance'?'retired-instance':view.process_instance_id})});
      });
      await panel.getByRole('checkbox').check();
      await panel.getByRole('button',{name:'确认删除端点',exact:true}).click();
      const expected=result==='unavailable' || result.startsWith('different_')?'暂时无法核对':result==='active'?'仍活动':'未找到目标墓碑';
      await expect(panel.getByRole('status')).toContainText(expected);
      await expect(panel.getByRole('button',{name:'确认删除端点',exact:true})).toBeDisabled();
      await page.evaluate(()=>window.dispatchEvent(new Event('focus')));
      await page.getByRole('navigation',{name:'主导航'}).getByRole('link',{name:'模型',exact:true}).click();
      await page.getByRole('navigation',{name:'主导航'}).getByRole('link',{name:'连接',exact:true}).click();
      await expect(panel.getByRole('status')).toContainText(expected);
      await expect(panel).toContainText(saved.endpoint_id);
      expect(writes).toBe(1);
      await page.unroute('**/api/connections/endpoints?*');
      await panel.getByRole('button',{name:'核对删除结果',exact:true}).click();
      await expect(panel.getByRole('status')).toContainText('墓碑已确认删除');
      expect(writes).toBe(1);
    } finally {await server.close();}
  });
}

test('another tab revision and an instance restart invalidate the confirmation and preserve create drafts',async({page,context})=>{
  const server=await memoryServer();
  try {
    const saved=await create(page,server.origin);
    await page.goto(server.origin+'/connections');
    const creator=page.getByRole('region',{name:'新建自定义端点',exact:true});
    await creator.getByRole('textbox',{name:'端点显示名',exact:true}).fill('保留的新建草稿');
    const panel=await open(page,saved.endpoint_id);
    await panel.getByRole('checkbox').check();
    const other=await context.newPage();
    await create(other,server.origin,'other-tab');await other.close();
    await page.evaluate(()=>window.dispatchEvent(new Event('focus')));
    await expect(panel.getByRole('checkbox')).not.toBeChecked();
    await expect(panel.getByRole('button',{name:'确认删除端点',exact:true})).toBeDisabled();
    await panel.getByRole('button',{name:'核对删除影响',exact:true}).click();
    await panel.getByRole('checkbox').check();
    await server.restart();
    await expect(panel.getByRole('checkbox')).not.toBeChecked();
    await expect(panel.getByRole('button',{name:'确认删除端点',exact:true})).toBeDisabled();
    await expect(creator.getByRole('textbox',{name:'端点显示名',exact:true})).toHaveValue('保留的新建草稿');
    await expect(panel).toContainText(saved.endpoint_id);
    const view=await (await page.request.get(server.origin+'/api/connections')).json();
    expect(view.endpoints.filter(endpoint=>endpoint.origin==='custom')).toHaveLength(2);
  } finally {await server.close();}
});
