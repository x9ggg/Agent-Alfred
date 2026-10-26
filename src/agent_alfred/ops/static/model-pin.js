import {node} from './dom.js';
import {settingsFocus} from './settings-focus.js';

/** @typedef {Record<string, any>} Wire */
const EMPTY={endpoint_id:'',model_id:'',wire_style_override:''};
const ERRORS=/** @type {Record<string,string>} */ ({
  stale_revision:'版本冲突；原编辑基线与草稿保留，请先核对当前模型设置。',
  external_change:'磁盘已被外部改动，当前读取可能仍为内存旧值；请重启后核对。',
  mutation_in_flight:'另一项设置正在保存，请稍后明确重试。',
  busy:'当前有运行占用，设置没有自动排队。',
  unknown_endpoint:'该端点已不在活动集合中，请核对端点身份。',
  endpoint_deleted:'该端点已删除，请选择活动端点。',
  settings_invalid:'设置无效或不可读，原文件不会被覆盖。',
  settings_schema_newer:'设置来自较新版本，禁止写回。',
  settings_write_failed:'写入失败，请核对保存状态。',
  settings_write_uncertain:'持久化结果不确定，请重启后核对；写入已暂停。',
  configuration_not_applied:'模型设置已保存但尚未应用，请修复后重新读取环境或重启。',
});
/** @param {Wire} value */
const identity=value=>JSON.stringify([value.endpoint_id,value.model_id,value.wire_style_override]);
/** @param {Wire} group */
const active=group=>['builtin','custom'].includes(group.origin);

/** One atomic manual pin, independent of catalog reads and assignment actions.
 * @param {HTMLElement} root
 * @param {{csrf:()=>string,readModels:()=>Promise<Wire|null>,onModels:(body:Wire)=>boolean}} options
 */
export function manualModelPin(root,options) {
  let values={...EMPTY},baseline={...EMPTY};
  /** @type {Wire|null} */let current=null;
  /** @type {Wire|null} */let submitted=null;
  let alive=true,connected=false,instance='',generation=0,operation=0;
  let revision=0,status='',message='',pending=false,checking=false;
  /** @type {number|null} */let compared=null;
  let externalInstance='',uncertainInstance='';
  const panel=node('section');panel.className='settings-group sy-panel';panel.setAttribute('aria-label','手动添加模型');
  const focus=settingsFocus(panel);
  const header=node('header'),heading=node('h2','手动添加模型');header.className='sy-panel-header';heading.className='sy-panel-eyebrow';
  const description=node('p','填写模型 ID，明确选择协议；一次保存并钉选，之后分别指派。');description.className='sy-panel-description';
  header.append(heading,description);
  const form=node('form');form.className='settings-endpoint-form sy-panel-body';
  const fields=node('div');fields.className='settings-endpoint-fields';
  /** @type {Map<string,HTMLInputElement|HTMLSelectElement>} */const controls=new Map();
  /** @param {'endpoint_id'|'model_id'|'wire_style_override'} key @param {string} text @param {boolean} select */
  function field(key,text,select) {
    const label=node('label',text);label.className='setting-endpoint-field';
    const control=select?node('select'):node('input');control.dataset.focusKey='manual-model:'+key;
    if(control instanceof HTMLInputElement){control.type='text';control.autocomplete='off';control.spellcheck=false;}
    control.addEventListener(select?'change':'input',()=>{
      values={...values,[key]:control.value};
      if(!pending && !['unknown','conflict'].includes(status))message='';
      update();
    });
    label.append(control);fields.append(label);controls.set(key,control);return control;
  }
  const endpoints=/** @type {HTMLSelectElement} */(field('endpoint_id','模型端点',true));
  field('model_id','模型 ID',false);
  const style=/** @type {HTMLSelectElement} */(field('wire_style_override','协议（必选）',true));
  for(const [value,text] of [['','请选择协议'],['openai','OpenAI Chat Completions'],['anthropic','Anthropic Messages']]) {
    const option=node('option',text);option.value=value;style.append(option);
  }
  const endpointFact=node('p');endpointFact.className='setting-help';
  const help=node('p','协议选择记为 user_declared（用户声明），它本身不会把 unknown 变为 supported：未验证，按你选择的形状尝试。连接观测与支持状态分别表达；目录未启用也能手动添加。');help.className='setting-help';
  const feedback=node('p');feedback.setAttribute('role','status');feedback.tabIndex=-1;
  const savedFact=node('p');savedFact.className='settings-metadata';
  const baseFact=node('p');baseFact.className='setting-help';
  const actions=node('div');actions.className='settings-actions';
  const save=node('button','保存并钉选模型');save.type='submit';save.className='sy-button-accent';save.dataset.focusKey='manual-model:save';
  const compare=node('button','核对手动钉选结果');compare.type='button';compare.dataset.focusKey='manual-model:compare';compare.onclick=()=>void compareCurrent();
  const adopt=node('button','基于当前版本继续编辑');adopt.type='button';adopt.dataset.focusKey='manual-model:adopt';
  adopt.onclick=()=>{
    if(!canAdopt())return;
    revision=current?.revision ?? revision;compared=null;submitted=null;status='';externalInstance='';uncertainInstance='';
    message='已采用当前版本；草稿保留，保存仍需明确点击，不会重送原请求。';update();
  };
  actions.append(save,compare,adopt);form.append(fields,endpointFact,help,savedFact,baseFact,actions,feedback);panel.append(header,form);root.append(panel);
  form.onsubmit=event=>{event.preventDefault();void submit();};

  function dirty() {
    return identity(values)!==identity(submitted && ['pending','unknown'].includes(status)?submitted:baseline);
  }
  function blocked() {return ['unknown','conflict'].includes(status);}
  function canAdopt() {
    return Boolean(connected && current?.status==='ok' && !pending && !checking && compared!==null && compared===current.revision
      && externalInstance!==instance && uncertainInstance!==instance);
  }
  function updateEndpoints() {
    const placeholder=node('option','请选择活动端点');placeholder.value='';
    const choices=[placeholder];
    for(const group of current?.endpoints || [])if(active(group)) {
      const option=node('option',`${group.display_name || group.definition?.display_name || group.endpoint_id} · ${group.endpoint_id} · ${group.origin==='custom'?'自定义':'内置'}`);
      option.value=group.endpoint_id;choices.push(option);
    }
    if(values.endpoint_id && !choices.some(option=>option.value===values.endpoint_id)) {
      const removed=node('option',`${values.endpoint_id} · 已不在活动集合`);removed.value=values.endpoint_id;removed.disabled=true;choices.push(removed);
    }
    endpoints.replaceChildren(...choices);endpoints.value=values.endpoint_id;
  }
  function update() {
    const group=current?.endpoints?.find((/** @type {Wire} */ row)=>row.endpoint_id===values.endpoint_id && active(row));
    const valid=Boolean(group && values.model_id.trim() && ['openai','anthropic'].includes(values.wire_style_override));
    save.disabled=!connected || current?.status!=='ok' || pending || checking || blocked() || !valid || (!dirty() && status==='saved');
    compare.hidden=!blocked();compare.disabled=!connected || pending || checking;
    adopt.hidden=!blocked();adopt.disabled=!canAdopt();
    endpointFact.textContent=group
      ? `${group.origin==='custom'?'自定义端点':'内置端点'} · ${group.endpoint_id}；${group.definition?.authentication?.mode==='none'?'无需密钥；':''}${group.configured===false?'未配置：'+(group.configuration_issue || 'endpoint_unconfigured')+'；仍可钉选与指派，调用时将拒绝缺项。':group.configured===true?'已配置；连接与协议仍需各自核对。':'配置状态未知。'}${group.application_state && group.application_state!=='applied'?' 应用状态：'+group.application_state+'。':''}`
      : values.endpoint_id?'端点已不在活动集合中；草稿保留，请核对稳定身份。':'请选择活动端点；显示名称可以相同，请核对 endpoint_id。';
    const target=submitted || values;
    const saved=current?.endpoints?.find((/** @type {Wire} */ row)=>row.endpoint_id===target.endpoint_id)?.models?.find((/** @type {Wire} */ row)=>row.model_id===target.model_id);
    savedFact.textContent=target.model_id?`当前保存值：${target.endpoint_id} / ${target.model_id} · ${saved?.pinned?'已钉选 · '+(saved.wire_style || '未知协议')+' / '+(saved.wire_style_source || '未知来源'):'未见钉选记录'}${blocked()?'；当前观察不能证明原请求的提交结果。':''}`:'';
    baseFact.textContent=current?`编辑基线 revision ${revision}；当前 revision ${current.revision}`:'';
    feedback.textContent=(message || (!connected?'连接尚未同步；草稿可编辑，保存暂停。':current?.status!=='ok'?`模型设置不可写：${current?.status || '读取中'}`:dirty()?'未保存':''))+(pending || blocked() ? dirty()?'；还有新编辑，冻结请求不会覆盖输入。':'':'');
    if(status==='saved' && dirty())feedback.textContent=message+'；还有新编辑，原提交不会覆盖输入。';
  }
  async function submit() {
    if(save.disabled || !alive || !options.csrf() || !current)return;
    const frozen={...values},epoch=generation,attempt=++operation;
    const focusRequest=document.activeElement===save?focus.capture():null;
    submitted=frozen;compared=null;pending=true;status='pending';message='正在保存模型 ID 与协议；后续编辑不会改写本次请求。';update();
    try {
      const response=await fetch('/api/settings',{method:'POST',headers:{'Content-Type':'application/json','x-agent-alfred-csrf':options.csrf()},body:JSON.stringify({op:'pin',expected_revision:revision,...frozen})});
      const body=await response.json();
      if(!alive || epoch!==generation || attempt!==operation)return;
      if(!response.ok) {
        const cause=body.cause || body.code;
        const uncertain=body.save_state==='unknown' || body.code==='settings_write_uncertain';
        const saved=body.save_state==='saved';
        status=uncertain || saved?'unknown':body.code==='settings_conflict'?'conflict':'failed';
        if(body.cause==='external_change')externalInstance=instance;
        if(uncertain)uncertainInstance=instance;
        if(!blocked())submitted=null;
        message=`${saved?'已保存但尚未应用；请核对当前设置与端点应用状态。':uncertain?ERRORS.settings_write_uncertain:ERRORS[cause] || ERRORS[body.code] || '保存失败，请核对。'} (${body.code || 'unknown'}${body.cause?' / '+body.cause:''})`;
      } else {
        const group=body.endpoints?.find((/** @type {Wire} */ row)=>row.endpoint_id===frozen.endpoint_id && active(row));
        const model=group?.models?.find((/** @type {Wire} */ row)=>row.model_id===frozen.model_id);
        if(body.process_instance_id!==instance || body.status!=='ok' || !Number.isInteger(body.revision) || body.revision<=revision
            || !model?.pinned || model.wire_style!==frozen.wire_style_override || model.wire_style_source!=='user_declared')throw new Error('pin_receipt_unconfirmed');
        baseline=frozen;submitted=null;revision=body.revision;status='saved';message='已确认钉选；协议是用户声明，主模型与辅助小模型仍需分别显式指派。';
        options.onModels(body);
      }
    } catch {
      if(alive && epoch===generation && attempt===operation){status='unknown';message='钉选保存结果未确认；先核对当前值，不会自动重送。';}
    } finally {
      if(alive && epoch===generation && attempt===operation){pending=false;update();focus.restore(focusRequest,feedback);}
    }
  }
  async function compareCurrent() {
    if(!alive || !connected || pending || checking || !blocked())return;
    const epoch=generation,attempt=operation;
    checking=true;compared=null;update();
    const body=await options.readModels();
    if(!alive || epoch!==generation || attempt!==operation)return;
    checking=false;
    if(body?.status==='ok' && body.process_instance_id===instance && body.revision===current?.revision && externalInstance!==instance && uncertainInstance!==instance) {
      compared=body.revision;message='已核对当前保存值；原提交结果仍需区分，采用当前版本后才能再次明确保存。';
    } else message='当前值无法安全采用；原请求与草稿保留。读取失败、旧实例或持久化不确定不能解除保护。';
    update();
  }
  update();
  return {
    /** @param {Wire|null} body @param {boolean} online @param {string} processInstance */
    sync(body,online,processInstance) {
      const changed=Boolean(instance && processInstance && instance!==processInstance),disconnected=connected && !online;
      if(changed || disconnected) {
        generation++;operation++;compared=null;checking=false;
        if(pending){status='unknown';message='连接或运行实例已变化，原钉选结果未确认；保留草稿，不会自动重送。';}
        if(changed && (dirty() || blocked())){status='unknown';message='运行实例已变更；保留原草稿，先核对当前版本。';}
        pending=false;if(changed)current=null;
      }
      if(processInstance)instance=processInstance;
      connected=online;
      if(body && (!body.process_instance_id || body.process_instance_id===instance)) {
        current=body;if(!dirty() && !blocked() && !pending)revision=body.revision;
        updateEndpoints();
      }
      update();
    },
    readStarted(){compared=null;update();},
    leaveState:()=>({dirty:dirty(),pending,summary:'模型有未提交输入；已提交的钉选不因离开而撤销，原请求不会自动重送。'}),
    close(){alive=false;focus.close();generation++;operation++;},
  };
}
