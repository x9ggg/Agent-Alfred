// UI-component boundary: the real Dashboard shell serves these public DTOs.
// This fixture does not establish Host pin/assignment or provider behavior.
export async function manualModels(page, shared=null, origin='') {
  const entry=await (await page.request.get(origin+'/api/entry')).json();
  const model=(endpoint_id,model_id,style='openai')=>({
    endpoint_id,model_id,sources:['pinned'],display_name:null,display_name_override:null,
    pinned:true,assignable:true,support:'unknown',support_basis:null,
    wire_style:style,wire_style_source:'user_declared',
    support_label:'未验证，按你选择的形状尝试',reason:null,
    disable_code:null,disable_dimension:null,price_override:null,probe:false,probe_enabled:false,
  });
  const endpoint=(endpoint_id,configured)=>({
    endpoint_id,display_name:'同名服务',origin:'custom',configured,
    configuration_issue:configured?null:'base_url_missing',application_state:'applied',
    definition:{display_name:'同名服务',base_url_source:{mode:'environment',variable:'FIXTURE_BASE_URL'},authentication:{mode:'none'},catalog_kind:'disabled'},
    catalog_enabled:false,base_url:configured?'http://127.0.0.1:8123/v1':null,
    observation:{state:configured?'configured_untested':'unconfigured',reason:null,checked_at:null,checked_via:null},
    catalog:{health:'unfetched',last_success_at:null,last_error:null,retry_at:null},models:[],
  });
  const state=shared || {
    view:{status:'ok',revision:0,process_instance_id:entry.instance_id,
      assignments:{primary:{endpoint_id:'openai',model_id:'fixture-primary'},retrieval_gate:null},
      endpoints:[
        {...endpoint('openai',false),display_name:'openai',origin:'builtin',definition:null,catalog_enabled:true,models:[model('openai','fixture-primary')]},
        endpoint('custom-offline',true),endpoint('custom-unconfigured',false),
        {...endpoint('legacy-missing',false),origin:'unknown',configuration_issue:'unknown_endpoint',models:[{...model('legacy-missing','old-model'),assignable:false,disable_code:'unknown_endpoint'}]},
      ]},
    posts:[],reads:[],calls:[],readHandler:null,writeHandler:null,
  };
  const snapshot=()=>structuredClone(state.view);
  async function send(route,body,status=200) {
    await route.fulfill({status,contentType:'application/json',body:JSON.stringify(body)});
  }
  function apply(body) {
    if(body.expected_revision!==state.view.revision)return {status:409,body:{code:'settings_conflict',cause:'stale_revision'}};
    const group=state.view.endpoints.find(e=>e.endpoint_id===body.endpoint_id);
    if(!group || !['builtin','custom'].includes(group.origin))return {status:404,body:{code:'unknown_endpoint'}};
    if(body.op==='pin') {
      const row=model(body.endpoint_id,body.model_id,body.wire_style_override);
      group.models=group.models.filter(m=>m.model_id!==body.model_id).concat(row);
    } else if(body.op==='assign')state.view.assignments[body.slot]={endpoint_id:body.endpoint_id,model_id:body.model_id};
    state.view.revision++;
    return {status:200,body:snapshot()};
  }
  await page.route(/\/api\/models(?:\?.*)?$/,async route=>{
    state.reads.push(route.request().url());
    if(state.readHandler)return state.readHandler(route,{snapshot,send});
    await send(route,snapshot());
  });
  await page.route('**/api/settings',async route=>{
    const body=route.request().postDataJSON();state.posts.push(body);
    const result=apply(body);
    if(state.writeHandler)return state.writeHandler(route,result,{send,snapshot});
    await send(route,result.body,result.status);
  });
  page.on('request',request=>{
    const url=new URL(request.url());
    if(request.method()==='POST' && ['/api/sessions','/api/runs'].includes(url.pathname))state.calls.push(url.pathname);
  });
  return {state,snapshot,send,apply};
}
