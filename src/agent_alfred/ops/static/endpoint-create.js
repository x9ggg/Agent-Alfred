import {node} from './dom.js';
import {settingsFocus} from './settings-focus.js';

/** @typedef {Record<string, any>} Wire */
const STORAGE = 'alfred.endpoint-create.v1';
const EMPTY = {display_name:'', source_mode:'literal', url:'', address_variable:'', auth_mode:'environment', key_variable:'', catalog_kind:'disabled'};
const ERROR = /** @type {Record<string,string>} */ ({
  stale_revision:'版本冲突，冻结提交和新编辑已保留；先核对当前版本。',
  external_change:'磁盘已被外部改动；当前读取仍可能是内存旧值。请重启后核对，不能直接覆盖。',
  mutation_in_flight:'另一项操作占用写入，请稍后明确重试。',
  recording_unavailable:'记录服务不可用。', admission_failed:'准入失败，请核对实例状态。',
  settings_invalid:'设置无效或不可读，原文件不会被覆盖。',
  settings_schema_newer:'设置来自较新版本，禁止写回。',
  settings_write_uncertain:'持久化结果不确定；新写入与模型准入已暂停，请重启后核对。',
  settings_write_failed:'配置写入失败，请核对保存状态。',
  configuration_not_applied:'配置已保存但未应用，请修复后重新读取 .env 或重启。',
  create_request_conflict:'同一创建请求对应了另一份定义，请保留本次请求并核对。',
  invalid_endpoint_definition:'端点定义无效，请核对输入。',
});

/** Own one create draft and its frozen operation across reads and navigation.
 * @param {HTMLElement} root
 * @param {{csrf:()=>string,readConnections:()=>Promise<Wire|null>,onConnections:(body:Wire)=>void,onChanged:()=>void}} options
 */
export function endpointCreation(root, options) {
  /** @type {Record<string,string>} */let values={...EMPTY};
  /** @type {Wire|null} */ let frozen=null;
  /** @type {Wire|null} */ let current=null;
  let alive=true, connected=false, instance='', generation=0, operation=0, read=0;
  let status='', message='', pending=false, checking=false, compared=false, autoChecked=false;
  let storageFailed=false;
  try {
    const saved=JSON.parse(sessionStorage.getItem(STORAGE) || 'null');
    if(saved?.version===1) {
      values={...EMPTY,...saved.values};frozen=saved.frozen;status=saved.status || '';message=saved.message || '';
      instance=frozen?.process_instance_id || '';
      if(status==='pending'){status='unknown';message='原创建结果未确认；先核对回执，不会自动重送。';}
    }
  } catch {storageFailed=true;}
  const panel=node('section');panel.className='settings-group sy-panel endpoint-create';panel.setAttribute('aria-label','新建自定义端点');
  const focus=settingsFocus(panel);
  const header=node('header'),heading=node('h2','新建自定义端点');header.className='sy-panel-header';heading.className='sy-panel-eyebrow';
  header.append(heading,node('p','密钥由环境提供，保存配置不会测试连接。'));
  const form=node('form');form.className='settings-endpoint-form sy-panel-body';
  const fields=node('div');fields.className='settings-endpoint-fields';
  /** @type {Map<string,HTMLInputElement|HTMLSelectElement>} */const controls=new Map();
  /** @param {string} key @param {string} label @param {string[][]|null} [choices] */
  function field(key,label,choices=null) {
    const wrapper=node('label',label);wrapper.className='setting-endpoint-field';
    const control=choices?node('select'):node('input');control.dataset.focusKey='endpoint-create:'+key;
    if(control instanceof HTMLInputElement){control.type='text';control.autocomplete='off';}
    if(control instanceof HTMLSelectElement)for(const [value,text] of choices || []){const option=node('option',text);option.value=value;control.append(option);}
    control.value=values[key] || '';
    control.addEventListener('input',()=>{
      values={...values,[key]:control.value};persist();update();
    });
    wrapper.append(control);fields.append(wrapper);controls.set(key,control);return wrapper;
  }
  field('display_name','端点显示名');
  field('source_mode','Base URL 来源',[['literal','直接地址'],['environment','环境变量引用']]);
  const literal=field('url','Base URL');
  const address=field('address_variable','地址环境变量');
  field('auth_mode','认证方式',[['environment','密钥环境变量'],['none','无需密钥']]);
  const credential=field('key_variable','密钥环境变量');
  field('catalog_kind','目录类型',[['disabled','不启用目录'],['openai','OpenAI 标准目录'],['anthropic','Anthropic 标准目录']]);
  const help=node('p','环境变量只填写变量名，例如 MY_BASE_URL、MY_API_KEY；不要填写密钥正文。');help.className='setting-help';
  const fact=node('p');fact.setAttribute('role','status');fact.tabIndex=-1;
  const operationFact=node('p');operationFact.className='settings-metadata';
  const actions=node('div');actions.className='settings-actions';
  const save=node('button','保存新端点');save.type='submit';save.className='sy-button-accent';save.dataset.focusKey='endpoint-create:save';
  const lookup=node('button','核对创建结果');lookup.type='button';lookup.dataset.focusKey='endpoint-create:lookup';lookup.onclick=()=>void reconcile();
  const compare=node('button','核对当前版本并保留草稿');compare.type='button';compare.dataset.focusKey='endpoint-create:compare';compare.onclick=()=>void compareVersion();
  const retry=node('button','重试同一次创建');retry.type='button';retry.dataset.focusKey='endpoint-create:retry';retry.onclick=()=>void submit(true);
  const another=node('button','开始另一项创建（保留草稿）');another.type='button';another.dataset.focusKey='endpoint-create:another';
  another.onclick=()=>{if(pending)return;frozen=null;status='';message='已开始另一项创建；下一次保存会生成新的请求身份。';compared=false;autoChecked=false;operation++;read++;persist();update();};
  actions.append(save,lookup,compare,retry,another);form.append(fields,help,fact,operationFact,actions);panel.append(header,form);root.append(panel);
  form.onsubmit=event=>{event.preventDefault();void submit(false);};

  function definition() {
    return {
      display_name:values.display_name,
      base_url_source:values.source_mode==='literal'?{mode:'literal',url:values.url}:{mode:'environment',variable:values.address_variable},
      authentication:values.auth_mode==='none'?{mode:'none'}:{mode:'environment',variable:values.key_variable},
      catalog_kind:values.catalog_kind,
    };
  }
  function persist() {
    try {sessionStorage.setItem(STORAGE,JSON.stringify({version:1,values,frozen,status,message}));}
    catch {storageFailed=true;}
  }
  function dirty() {
    const baseline=frozen?.values || EMPTY;
    return JSON.stringify(values)!==JSON.stringify(baseline);
  }
  function update() {
    literal.hidden=values.source_mode!=='literal';address.hidden=values.source_mode!=='environment';credential.hidden=values.auth_mode==='none';
    for(const key of ['url','address_variable','key_variable']){
      const control=controls.get(key);if(control)control.disabled=Boolean((key==='url'?literal:key==='address_variable'?address:credential).hidden);
    }
    const writable=connected && current?.settings_status==='ok';
    save.disabled=!writable || pending || Boolean(frozen);
    lookup.hidden=!frozen;lookup.disabled=!connected || pending || checking;
    compare.hidden=!frozen || ['saved','deleted'].includes(status);compare.disabled=!writable || pending || checking;
    retry.hidden=!frozen || ['saved','deleted'].includes(status);
    retry.disabled=!writable || pending || checking || (status==='conflict' && !compared) || status==='uncertain';
    another.hidden=!frozen;another.disabled=pending || checking;
    another.textContent=['saved','deleted'].includes(status)?'开始另一项创建（保留草稿）':'放弃本次核对并开始另一项创建';
    const edits=frozen && dirty()?'；还有新编辑，原提交不会覆盖这些输入。':'';
    fact.textContent=(message || (!connected?'连接中断，草稿保留，保存暂停。':current?.settings_status && current.settings_status!=='ok'?`模型设置不可写：${current.settings_status}`:''))+edits+(storageFailed?'；浏览器存储不可用，请保留本页以免丢失草稿。':'');
    operationFact.textContent=frozen?`创建请求 ${frozen.request_id} · 保存 ${frozen.save_state || 'unknown'} · 应用 ${frozen.application_state || 'unknown'}${frozen.endpoint_id?' · '+frozen.endpoint_id:''}`:'';
  }
  /** @param {boolean} same */
  async function submit(same) {
    if(!alive || !connected || !options.csrf() || pending || current?.settings_status!=='ok')return;
    if(same){if(!frozen || (status==='conflict' && !compared) || status==='uncertain')return;}
    else {
      if(frozen)return;
      frozen={request_id:crypto.randomUUID(),definition:definition(),values:{...values},expected_revision:current.settings_revision,process_instance_id:instance,save_state:'unknown',application_state:'unknown'};
    }
    if(!frozen)return;
    if(compared){frozen.expected_revision=current.settings_revision;compared=false;}
    const submitted=frozen, epoch=generation, attempt=++operation;
    const focusRequest=document.activeElement===save || document.activeElement===retry?focus.capture():null;
    pending=true;status='pending';message='正在保存冻结定义…';persist();update();
    try {
      const response=await fetch('/api/connections/endpoints',{method:'POST',headers:{'Content-Type':'application/json','x-agent-alfred-csrf':options.csrf()},body:JSON.stringify({op:'create',expected_revision:submitted.expected_revision,request_id:submitted.request_id,definition:submitted.definition})});
      const body=await response.json();
      if(!alive || epoch!==generation || attempt!==operation || submitted!==frozen)return;
      if(response.ok && body.request_id===submitted.request_id && body.process_instance_id===instance) {
        status='saved';frozen={...submitted,save_state:body.save_state,application_state:body.application_state,endpoint_id:body.endpoint_id};
        message=body.application_state==='applied'?'已确认保存；配置已应用，保存不代表连接成功。':'已确认保存；配置尚未应用，请核对端点生效状态。';
        if(body.connections)options.onConnections(body.connections);options.onChanged();
      } else if(!response.ok) {
        const cause=body.cause || body.code;
        frozen={...submitted,save_state:body.save_state || 'not_saved',application_state:body.application_state || 'not_applied',endpoint_id:body.endpoint_id};
        status=body.save_state==='saved'?'saved':body.save_state==='unknown'?'uncertain':body.code==='settings_conflict'?'conflict':'failed';
        message=`${body.save_state==='unknown'?ERROR.settings_write_uncertain:ERROR[cause] || ERROR[body.code] || '创建失败，请核对。'} (${body.code}${body.cause?' / '+body.cause:''})`;
        if(body.cause==='external_change')frozen.external_change_instance=instance;
        compared=false;
        if(body.save_state==='saved')options.onChanged();
      } else throw new Error('receipt_identity_unknown');
    } catch {
      if(alive && epoch===generation && attempt===operation && submitted===frozen){status='unknown';message='创建响应丢失，保存结果未确认；正在读取持久回执，不会自动重送。';}
    } finally {
      if(alive && epoch===generation && attempt===operation){pending=false;persist();update();focus.restore(focusRequest,fact);if(status==='unknown')void reconcile();}
    }
  }
  async function reconcile() {
    if(!alive || !connected || !frozen || pending || checking)return;
    const requestId=frozen.request_id, epoch=generation, attempt=++read;
    checking=true;update();
    try {
      const response=await fetch('/api/connections/endpoints?'+new URLSearchParams({request_id:requestId}));
      const body=await response.json();
      if(!alive || epoch!==generation || attempt!==read || frozen?.request_id!==requestId)return;
      if(!response.ok || body.request_id!==requestId || body.process_instance_id!==instance)throw new Error('receipt_unavailable');
      if(body.status==='active' || body.status==='deleted') {
        status=body.status==='active'?'saved':'deleted';
        frozen={...frozen,save_state:'saved',endpoint_id:body.endpoint_id};
        message=body.status==='active'?'持久回执已确认保存；正在核对当前应用状态。':'原创建已保存，该端点现已删除；同一次创建不会复活它。';
        const view=await options.readConnections();
        if(!alive || epoch!==generation || attempt!==read || frozen?.request_id!==requestId)return;
        const row=view?.endpoints?.find((/** @type {Wire} */ item)=>item.endpoint_id===body.endpoint_id);
        if(row){frozen.application_state=row.application_state;message=row.application_state==='applied'?'持久回执已确认保存；配置已应用，连接尚需单独核对。':'持久回执已确认保存；配置尚未应用。';}
      } else if(body.status==='not_found') {
        if(status!=='conflict' && status!=='uncertain')status='unknown';
        message='未找到持久回执；这不能证明原请求未执行或以后不会完成。可继续核对，或明确重试同一次创建。';
      } else throw new Error('receipt_unavailable');
    } catch {
      if(alive && epoch===generation && attempt===read){message='创建回执暂时无法核对；保留原请求和草稿，不能当作未执行。';}
    } finally {if(alive && epoch===generation && attempt===read){checking=false;persist();update();}}
  }
  async function compareVersion() {
    if(!frozen || pending || checking)return;
    const epoch=generation, requestId=frozen.request_id;
    checking=true;update();
    const body=await options.readConnections();
    if(!alive || epoch!==generation || frozen?.request_id!==requestId){checking=false;update();return;}
    checking=false;
    if(body?.settings_status==='ok' && body.process_instance_id===instance && frozen.external_change_instance!==instance){compared=true;message='已核对当前版本；草稿仍保留。明确重试将复用原请求和冻结定义。';}
    else message='当前版本仍无法安全采用；原请求与草稿保留。外部改动需重启后核对。';
    persist();update();
  }
  update();
  return {
    /** @param {Wire|null} body @param {boolean} online @param {string} processInstance */
    sync(body,online,processInstance) {
      const changed=Boolean(instance && processInstance && instance!==processInstance);
      const disconnected=connected && !online;
      if(changed || disconnected){generation++;operation++;read++;pending=false;checking=false;compared=false;if(changed)current=null;if(frozen && (status==='pending' || (changed && status==='uncertain'))){status='unknown';message='连接或运行实例已变化，原创建结果未确认；不会自动重送。';}autoChecked=false;}
      if(processInstance)instance=processInstance;
      connected=online;if(body)current=body;
      persist();update();
      if(connected && current && frozen && ['unknown','uncertain'].includes(status) && !autoChecked){autoChecked=true;void reconcile();}
    },
    leaveState:()=>({dirty:dirty(),pending,summary:'自定义端点有未提交输入；离开仅放弃新编辑，已提交创建仍可能完成，原请求身份将保留供核对。'}),
    close(){alive=false;focus.close();generation++;operation++;read++;if(frozen && ['pending','unknown','uncertain','conflict'].includes(status)){if(status==='pending')status='unknown';values={...frozen.values};persist();}else {try{sessionStorage.removeItem(STORAGE);}catch{/* In-memory drafts still survive while mounted. */}}},
  };
}
