import {node} from './dom.js';
import {settingsFocus} from './settings-focus.js';

/** @typedef {Record<string, any>} Wire */
const STORAGE='alfred.endpoint-edit.v1';
const ERRORS=/** @type {Record<string,string>} */({
  stale_revision:'版本冲突，冻结提交与新草稿已保留；请明确核对当前版本。',
  external_change:'磁盘已被外部改动；请重启后核对，内存旧值不能解除冲突。',
  mutation_in_flight:'另一项操作占用写入，请稍后明确重试。',
  recording_unavailable:'记录服务不可用。',admission_failed:'准入失败，请核对运行实例。',
  settings_write_failed:'写入失败，请核对保存状态。',
  settings_write_uncertain:'持久化结果不确定；模型准入与写入暂停，请重启后核对。',
  configuration_not_applied:'新定义已保存但未应用；请修复后显式重新读取 .env 或重启。',
  invalid_endpoint_definition:'定义无效，请核对输入。',endpoint_deleted:'端点已删除，请核对当前版本。',
  unknown_endpoint:'端点身份不存在，请核对当前版本。',endpoint_readonly:'内置端点只读。',
});

/** @param {Wire} definition */
function fieldsFrom(definition) {
  return {
    display_name:definition.display_name || '',source_mode:definition.base_url_source.mode,
    url:definition.base_url_source.url || '',address_variable:definition.base_url_source.variable || '',
    auth_mode:definition.authentication.mode,key_variable:definition.authentication.variable || '',
    catalog_kind:definition.catalog_kind,
  };
}

/** Compare the complete declaration at an exact target revision.
 * @param {Wire} definition
 */
function normalized(definition) {
  return {...definition,display_name:definition.display_name.trim(),
    base_url_source:definition.base_url_source.mode==='literal'
      ?{mode:'literal',url:definition.base_url_source.url.replace(/\/+$/,'')}
      :definition.base_url_source};
}

/** One endpoint edit owns a draft and an immutable submitted definition.
 * @param {HTMLElement} root
 * @param {{csrf:()=>string,readConnections:()=>Promise<Wire|null>,onConnections:(body:Wire)=>void,onChanged:()=>void}} options
 */
export function endpointEditing(root,options) {
  /** @type {Wire|null} */let current=null;
  /** @type {Wire|null} */let baseline=null;
  /** @type {number|null} */let baselineRevision=null;
  /** @type {Wire|null} */let frozen=null;
  /** @type {{revision:number,row:Wire,instance:string}|null} */let compared=null;
  /** @type {Record<string,string>} */let values={};
  let endpointId='',instance='',status='',message='',alive=true,connected=false;
  let generation=0,operation=0,read=0,pending=false,checking=false,autoChecked=false,storageFailed=false;
  try {
    const saved=JSON.parse(sessionStorage.getItem(STORAGE) || 'null');
    if([1,2].includes(saved?.version)){endpointId=saved.endpointId;baseline=saved.baseline;baselineRevision=saved.version===2 && Number.isInteger(saved.baselineRevision) && saved.baselineRevision>=0 && typeof saved.instance==='string' && saved.instance?saved.baselineRevision:null;values=saved.values;frozen=saved.frozen;status=saved.status;message=saved.message;instance=saved.instance || '';if(status==='pending'){status='unknown';message='原编辑结果未确认；保留冻结提交，不会自动重送。';}}
  } catch {storageFailed=true;}
  const panel=node('section');panel.className='settings-group sy-panel endpoint-edit';panel.setAttribute('aria-label','编辑自定义端点');panel.hidden=!endpointId;
  const focus=settingsFocus(panel);
  const header=node('header'),heading=node('h2','编辑自定义端点');header.className='sy-panel-header';heading.className='sy-panel-eyebrow';
  header.append(heading,node('p','保存完整定义；连接观测、配置应用和保存结果分别核对。'));
  const form=node('form');form.className='settings-endpoint-form sy-panel-body';
  const identity=node('p');identity.className='settings-metadata';
  const fields=node('div');fields.className='settings-endpoint-fields';
  /** @type {Map<string,HTMLInputElement|HTMLSelectElement>} */const controls=new Map();
  /** @param {string} key @param {string} label @param {string[][]|null} [choices] */
  function field(key,label,choices=null) {
    const wrapper=node('label',label);wrapper.className='setting-endpoint-field';
    const control=choices?node('select'):node('input');control.dataset.focusKey='endpoint-edit:'+key;
    if(control instanceof HTMLInputElement){control.type='text';control.autocomplete='off';}
    if(control instanceof HTMLSelectElement)for(const [value,text] of choices || []){const option=node('option',text);option.value=value;control.append(option);}
    control.addEventListener('input',()=>{values={...values,[key]:control.value};persist();update();});
    wrapper.append(control);fields.append(wrapper);controls.set(key,control);return wrapper;
  }
  field('display_name','端点显示名');
  field('source_mode','Base URL 来源',[['literal','直接地址'],['environment','环境变量引用']]);
  const literal=field('url','Base URL');
  const environment=field('address_variable','地址环境变量');
  field('auth_mode','认证方式',[['environment','密钥环境变量'],['none','无需密钥']]);
  const credential=field('key_variable','密钥环境变量');
  field('catalog_kind','目录类型',[['disabled','不启用目录'],['openai','OpenAI 标准目录'],['anthropic','Anthropic 标准目录']]);
  const help=node('p','只填写环境变量名；隐藏分支不会提交。保存不触发连接测试。');help.className='setting-help';
  const fact=node('p');fact.setAttribute('role','status');fact.tabIndex=-1;
  const receipt=node('p');receipt.className='settings-metadata';
  const actions=node('div');actions.className='settings-actions';
  const save=node('button','保存端点修改');save.type='submit';save.className='sy-button-accent';save.dataset.focusKey='endpoint-edit:save';
  const compare=node('button','核对当前版本并保留草稿');compare.type='button';compare.dataset.focusKey='endpoint-edit:compare';compare.onclick=()=>void reconcile(true);
  const retry=node('button','重试冻结的修改');retry.type='button';retry.dataset.focusKey='endpoint-edit:retry';retry.onclick=()=>void submit(true);
  const resume=node('button','采用当前版本并继续编辑');resume.type='button';resume.dataset.focusKey='endpoint-edit:resume';
  resume.onclick=()=>{const adoption=compared || (status==='saved' && current?.settings_status==='ok'?{row:currentRow(),revision:current.settings_revision,instance}:null);if(pending || checking || !adoption?.row || adoption.instance!==instance)return;baseline=adoption.row;baselineRevision=adoption.revision;frozen=null;status='';message='已采用当前版本；新草稿保留，只有再次保存才会提交。';compared=null;operation++;read++;persist();update();};
  const cancel=node('button','放弃草稿并关闭编辑');cancel.type='button';cancel.dataset.focusKey='endpoint-edit:cancel';
  cancel.onclick=()=>{if(pending || checking)return;if(frozen && !['saved','failed','deleted'].includes(status)){message='原提交结果尚未核对；请先核对当前版本，冻结提交仍保留。';update();return;}endpointId='';baseline=null;baselineRevision=null;frozen=null;values={};status='';message='';persist();update();};
  actions.append(save,compare,retry,resume,cancel);form.append(identity,fields,help,fact,receipt,actions);panel.append(header,form);root.append(panel);
  form.onsubmit=event=>{event.preventDefault();void submit(false);};

  function currentRow() {return current?.endpoints?.find((/** @type {Wire} */ row)=>row.endpoint_id===endpointId);}
  function dirty() {return baseline!==null && JSON.stringify(values)!==JSON.stringify(frozen?.values || fieldsFrom(baseline.definition));}
  function persist() {
    try {if(endpointId)sessionStorage.setItem(STORAGE,JSON.stringify({version:2,endpointId,baseline,baselineRevision,values,frozen,status,message,instance}));else sessionStorage.removeItem(STORAGE);}
    catch {storageFailed=true;}
  }
  function definition() {
    return {display_name:values.display_name,
      base_url_source:values.source_mode==='literal'?{mode:'literal',url:values.url}:{mode:'environment',variable:values.address_variable},
      authentication:values.auth_mode==='none'?{mode:'none'}:{mode:'environment',variable:values.key_variable},catalog_kind:values.catalog_kind};
  }
  function update() {
    panel.hidden=!endpointId;
    literal.hidden=values.source_mode!=='literal';environment.hidden=values.source_mode!=='environment';credential.hidden=values.auth_mode==='none';
    for(const [key,control] of controls){if(control.value!==(values[key] || ''))control.value=values[key] || '';control.disabled=key==='url'?literal.hidden:key==='address_variable'?environment.hidden:key==='key_variable'?credential.hidden:false;}
    const writable=connected && current?.settings_status==='ok' && Boolean(currentRow());
    save.disabled=!writable || pending || checking || Boolean(frozen) || baselineRevision===null;
    const unproven=baseline && baselineRevision===null;
    compare.hidden=!frozen && !unproven;compare.disabled=!connected || pending || checking;
    retry.hidden=!frozen || ['saved','deleted'].includes(status);retry.disabled=!writable || pending || checking || !compared || status==='uncertain';
    resume.hidden=!frozen && !unproven;resume.disabled=!writable || pending || checking || (status!=='saved' && !compared);
    cancel.disabled=pending || checking;
    identity.textContent=endpointId?`${endpointId} · 编辑基于定义版本 ${baseline?.endpoint_revision ?? 'unknown'} · 当前设置版本 ${current?.settings_revision ?? 'unknown'}`:'';
    fact.textContent=(message || (!connected?'连接中断，草稿保留，保存暂停。':unproven?'原草稿的设置版本未确认；请核对当前版本并明确采用，不能按最新版本保存。':''))+(frozen && dirty()?'；还有新编辑，原提交不会覆盖这些输入。':'')+(storageFailed?'；浏览器存储不可用，请保留本页。':'');
    receipt.textContent=frozen?`冻结修改 · 目标 ${frozen.endpoint_id} · 原设置版本 ${frozen.expected_revision} · 保存 ${frozen.save_state || 'unknown'} · 应用 ${frozen.application_state || 'unknown'}`:'';
  }
  /** @param {boolean} same */
  async function submit(same) {
    if(!alive || !connected || !options.csrf() || pending || checking || current?.settings_status!=='ok')return;
    if(same){if(!frozen || !compared || status==='uncertain')return;}
    else {if(frozen || !baseline || baselineRevision===null)return;frozen={endpoint_id:endpointId,definition:definition(),values:{...values},expected_revision:baselineRevision,endpoint_revision:baseline.endpoint_revision,process_instance_id:instance,save_state:'unknown',application_state:'unknown'};}
    if(!frozen)return;
    if(same && compared){frozen={...frozen,expected_revision:compared.revision,endpoint_revision:compared.row.endpoint_revision,process_instance_id:compared.instance};compared=null;}
    const submitted=frozen,epoch=generation,attempt=++operation;
    const focusRequest=document.activeElement===save || document.activeElement===retry?focus.capture():null;
    pending=true;status='pending';message='正在保存冻结定义…';persist();update();
    try {
      const response=await fetch('/api/connections/endpoints',{method:'POST',headers:{'Content-Type':'application/json','x-agent-alfred-csrf':options.csrf()},body:JSON.stringify({op:'update',expected_revision:submitted.expected_revision,endpoint_id:submitted.endpoint_id,definition:submitted.definition})});
      const body=await response.json();
      if(!alive || epoch!==generation || attempt!==operation || submitted!==frozen)return;
      if(response.ok && body.endpoint_id===submitted.endpoint_id && body.process_instance_id===instance){
        frozen={...submitted,save_state:body.save_state,application_state:body.application_state};status='saved';
        message=body.application_state==='applied'?'已确认保存；配置已应用，连接状态单独核对。':'已确认保存；配置尚未应用，请修复后重新读取 .env。';
        if(body.connections)options.onConnections(body.connections);options.onChanged();
      } else if(!response.ok) {
        frozen={...submitted,save_state:body.save_state || 'not_saved',application_state:body.application_state || 'not_applied'};
        status=body.save_state==='saved'?'saved':body.save_state==='unknown'?'uncertain':body.code==='settings_conflict'?'conflict':'failed';
        message=`${ERRORS[body.cause] || ERRORS[body.code] || '修改失败，请核对当前版本。'} (${body.code}${body.cause?' / '+body.cause:''})`;
        if(body.cause==='external_change')frozen.external_change_instance=instance;
        compared=null;if(body.save_state==='saved')options.onChanged();
      } else throw new Error('unknown_identity');
    } catch {if(alive && epoch===generation && attempt===operation && submitted===frozen){status='unknown';message='编辑响应丢失；正在按目标身份与版本核对，原提交不会自动重送。';}}
    finally {if(alive && epoch===generation && attempt===operation){pending=false;persist();update();focus.restore(focusRequest,fact);if(status==='unknown')void reconcile(false);}}
  }
  /** Only an explicit applicable read permits a new write after a conflict.
   * @param {boolean} explicit
   */
  async function reconcile(explicit) {
    if(!alive || !connected || (!frozen && (!baseline || baselineRevision!==null)) || pending || checking)return;
    const submitted=frozen,target=endpointId,epoch=generation,attempt=++read;
    checking=true;update();
    try {
      const view=await options.readConnections();
      if(!alive || epoch!==generation || attempt!==read || frozen!==submitted)return;
      const response=await fetch('/api/connections/endpoints?'+new URLSearchParams({endpoint_id:target}));
      const identity=await response.json();
      if(!alive || epoch!==generation || attempt!==read || frozen!==submitted)return;
      if(!response.ok || !view || endpointId!==target || identity.endpoint_id!==target || identity.process_instance_id!==instance
          || identity.settings_revision!==view.settings_revision || current?.settings_revision!==view.settings_revision)throw new Error('identity_unavailable');
      if(identity.status==='deleted'){
        status='deleted';compared=null;message='目标身份的墓碑已确认；原编辑是否先于删除完成不能归因。不会重发修改，原冻结定义与新草稿保留。';
      } else {
        const row=view.endpoints?.find((/** @type {Wire} */ item)=>item.endpoint_id===target);
        const applicable=view.settings_status==='ok' && view.process_instance_id===instance && (!submitted || view.settings_revision>=submitted.expected_revision)
          && identity.status==='active' && row && identity.endpoint_revision===row.endpoint_revision;
        const conflictCurrent=!submitted || status!=='conflict' || view.process_instance_id!==submitted.process_instance_id || view.settings_revision>submitted.expected_revision;
        if(!applicable || !conflictCurrent || submitted?.external_change_instance===instance || (status==='uncertain' && submitted?.process_instance_id===instance))throw new Error('current_version_unavailable');
        if(status==='uncertain')status='unknown';
        compared=explicit?{revision:view.settings_revision,row,instance}:null;
        if(!submitted){message='已核对当前版本；旧草稿保留，请明确采用后继续编辑。';return;}
        const changed=row.endpoint_revision>submitted.endpoint_revision;
        message=changed?`目标定义已推进到版本 ${row.endpoint_revision}；当前保存与应用状态可核对，原编辑回执仍未确认。`:'目标定义尚未推进；这不能证明原请求以后不会完成。';
        if(status==='unknown' && row.endpoint_revision===submitted.endpoint_revision+1 && view.settings_revision===submitted.expected_revision+1
            && JSON.stringify(normalized(row.definition))===JSON.stringify(normalized(submitted.definition))){
          status='saved';frozen={...submitted,save_state:'saved',application_state:identity.application_state};
        }
        if(status==='saved'){frozen={...frozen,application_state:identity.application_state};message=`已确认保存；当前应用状态 ${identity.application_state}。`;}
        if(explicit)message+=' 已核对当前版本；可采用当前版本继续编辑，或明确重试冻结修改。';
      }
    } catch {
      if(alive && epoch===generation && attempt===read){message='当前版本仍无法安全采用；冻结提交与草稿保留，不能把读取失败或陈旧读取当作未保存。';compared=null;}
    } finally {
      if(alive && epoch===generation && attempt===read){checking=false;persist();update();}
    }
  }
  update();
  return {
    /** @param {Wire} row @param {Wire} body */
    open(row,body) {
      if(row.origin!=='custom')return;
      if(endpointId && endpointId!==row.endpoint_id && (dirty() || frozen)){message='已有端点草稿或冻结提交；请先处理当前编辑。';panel.hidden=false;update();return;}
      if(endpointId!==row.endpoint_id || (!dirty() && !frozen)){endpointId=row.endpoint_id;baseline=row;baselineRevision=body.settings_revision;values=fieldsFrom(row.definition);frozen=null;status='';message='';compared=null;}
      current=body;instance=body.process_instance_id || instance;persist();update();panel.scrollIntoView({block:'nearest'});controls.get('display_name')?.focus({preventScroll:true});
    },
    /** @param {Wire|null} body @param {boolean} online @param {string} processInstance */
    sync(body,online,processInstance) {
      const changed=Boolean(instance && processInstance && instance!==processInstance),disconnected=connected && !online;
      if(changed || disconnected){generation++;operation++;read++;pending=false;checking=false;compared=null;autoChecked=false;if(changed){current=null;if(baseline && !frozen)baselineRevision=null;}if(frozen){if(status!=='saved')status=status==='uncertain'&&!changed?'uncertain':'unknown';message='连接或运行实例已变化；冻结修改与草稿保留，不会自动重送。';}}
      if(processInstance)instance=processInstance;connected=online;if(body)current=body;
      persist();update();
      if(connected && current && frozen && ['unknown','uncertain'].includes(status) && !autoChecked){autoChecked=true;void reconcile(false);}
    },
    leaveState:()=>({dirty:dirty(),pending,summary:'端点编辑有未保存输入；离开将放弃新编辑，已提交修改仍可能完成，冻结目标与版本保留供核对。'}),
    close(){alive=false;focus.close();generation++;operation++;read++;if(frozen && ['pending','unknown','uncertain','conflict'].includes(status)){if(status==='pending')status='unknown';values={...frozen.values};persist();}else {try{sessionStorage.removeItem(STORAGE);}catch{/* Keep the current page draft. */}}},
  };
}
