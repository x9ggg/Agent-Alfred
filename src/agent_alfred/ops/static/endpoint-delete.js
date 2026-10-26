import {node} from './dom.js';
import {settingsFocus} from './settings-focus.js';

/** @typedef {Record<string, any>} Wire */
const STORAGE='alfred.endpoint-delete.v1';
const ERRORS=/** @type {Record<string,string>} */ ({
  endpoint_in_use:'端点仍有引用，请先到 Models 改指派并取消钉选。',
  endpoint_readonly:'内置端点只读，不能删除。',
  unknown_endpoint:'目标身份未找到；不能据此推断原删除已成功。',
  stale_revision:'设置版本已变化，请重新核对删除影响。',
  external_change:'磁盘已被外部修改；当前页面可能仍是旧值，请重启后核对。',
  mutation_in_flight:'当前有运行或设置占用，请稍后重新核对。',
  recording_unavailable:'记录服务不可用，删除未受理。',
  admission_failed:'准入失败，请核对实例状态。',
  settings_write_failed:'写入失败，请核对保存状态。',
  configuration_not_applied:'删除已保存，资源清理尚未完成；请显式重新读取 .env 或重启恢复。',
  settings_write_uncertain:'持久化结果不确定；请重启后核对目标墓碑。',
});

/** The confirmation and frozen target survive reads; only explicit clicks write.
 * @param {HTMLElement} root
 * @param {{csrf:()=>string,readConnections:()=>Promise<Wire|null>,onConnections:(body:Wire)=>void,onChanged:()=>void}} options
 */
export function endpointDeletion(root,options) {
  /** @type {Wire|null} */let current=null;
  /** @type {Wire|null} */let target=null;
  /** @type {Wire|null} */let frozen=null;
  let alive=true,connected=false,instance='',generation=0,sequence=0,read=0;
  let pending=false,checking=false,reviewed=false,confirmed=false,autoChecked=false;
  let status='',message='',storageFailed=false;
  try {
    const saved=JSON.parse(sessionStorage.getItem(STORAGE) || 'null');
    if(saved?.version===1 && saved.target && saved.frozen) {
      target=saved.target;frozen=saved.frozen;status=saved.status;message=saved.message;
      if(status==='pending')status='unknown';
    }
  } catch {storageFailed=true;}
  const panel=node('section');panel.className='settings-group sy-panel endpoint-delete';panel.setAttribute('aria-label','删除自定义端点');
  const header=node('header'),heading=node('h2','删除自定义端点');header.className='sy-panel-header';heading.className='sy-panel-eyebrow';heading.tabIndex=-1;
  header.append(heading,node('p','先解除模型引用；删除保留运行历史，环境文件保持原样。'));
  const body=node('div');body.className='sy-panel-body';
  const identity=node('p'),impact=node('p'),references=node('ul'),fact=node('p'),receipt=node('p');
  identity.className='settings-endpoint-identity';receipt.className='settings-endpoint-identity';
  fact.setAttribute('role','status');fact.setAttribute('aria-live','polite');fact.tabIndex=-1;
  const models=node('a','到 Models 修复指派与钉选');models.href='/models';models.dataset.focusKey='endpoint-delete:models';
  const review=node('button','核对删除影响'),lookup=node('button','核对删除结果'),remove=node('button','确认删除端点'),cancel=node('button','关闭删除核对');
  review.dataset.focusKey='endpoint-delete:review';lookup.dataset.focusKey='endpoint-delete:lookup';remove.dataset.focusKey='endpoint-delete:confirm';cancel.dataset.focusKey='endpoint-delete:cancel';
  const label=node('label','我已核对目标身份、版本与影响，确认删除');label.className='endpoint-delete-ack';
  const check=node('input');check.type='checkbox';check.dataset.focusKey='endpoint-delete:ack';label.prepend(check);
  check.addEventListener('change',()=>{confirmed=check.checked;update();});
  const actions=node('div');actions.className='settings-endpoint-actions';actions.append(review,lookup,remove,cancel);
  body.append(identity,impact,references,models,label,actions,fact,receipt);panel.append(header,body);root.append(panel);
  const focus=settingsFocus(panel);
  review.onclick=()=>void compare();lookup.onclick=()=>void reconcile();remove.onclick=()=>void submit();
  cancel.onclick=()=>{
    if(pending || checking)return;
    const id=target?.endpoint_id;
    if(!frozen || status==='deleted'){target=null;frozen=null;status='';message='';}
    else {message='原删除结果仍待核对；冻结身份已保留，不会自动重送。';}
    reviewed=false;confirmed=false;persist();update();
    const trigger=[...root.querySelectorAll('button[data-delete-endpoint]')].find(button=>button instanceof HTMLButtonElement && button.dataset.deleteEndpoint===id);
    if(trigger instanceof HTMLElement)trigger.focus({preventScroll:true});
  };
  function persist() {
    try {
      if(frozen)sessionStorage.setItem(STORAGE,JSON.stringify({version:1,target,frozen,status,message}));
      else sessionStorage.removeItem(STORAGE);
    } catch {storageFailed=true;}
  }
  function update() {
    panel.hidden=!target;
    if(!target)return;
    identity.textContent=`${target.display_name} · ${target.endpoint_id} · 定义版本 ${target.endpoint_revision} · 设置版本 ${target.settings_revision}`;
    const blockers=target.deletion_blockers || [];
    impact.textContent=blockers.length?`删除被 ${blockers.length} 条模型引用阻挡。`:'当前核对没有钉选或指派引用。删除不会修改已记录的来源、Attempt、Token 和费用快照。';
    references.replaceChildren();
    for(const blocker of blockers){
      const slots=(blocker.assignment_slots || []).map((/** @type {string} */ slot)=>slot==='primary'?'主模型':slot==='retrieval_gate'?'辅助小模型':slot);
      references.append(node('li',`${blocker.model_id} · ${blocker.pinned?'已钉选':'引用'}${slots.length?' · '+slots.join('、'):' · 未指派'}`));
    }
    check.checked=confirmed;
    const writable=connected && current?.settings_status==='ok' && target.external_change_instance!==instance;
    check.disabled=!writable || !reviewed || pending || checking || blockers.length>0 || status==='deleted';
    remove.disabled=check.disabled || !confirmed;
    review.disabled=!connected || pending || checking || status==='deleted';
    lookup.hidden=!frozen;lookup.disabled=!connected || pending || checking;
    cancel.disabled=pending || checking;
    cancel.textContent=frozen && status!=='deleted'?'保留原操作供核对':'关闭删除核对';
    label.hidden=status==='deleted';remove.hidden=status==='deleted';review.hidden=status==='deleted';
    fact.textContent=(message || '核对当前目标与引用后，再明确确认删除。')+(storageFailed?' 浏览器存储不可用，请保留本页供核对。':'');
    receipt.textContent=frozen?`原删除目标 ${frozen.endpoint_id} · 实例 ${frozen.process_instance_id} · 设置版本 ${frozen.settings_revision} · 保存 ${frozen.save_state || 'unknown'} · 应用 ${frozen.application_state || 'unknown'}`:'';
  }
  async function compare() {
    if(!alive || !connected || !target || pending || checking)return;
    const selected=target.endpoint_id,epoch=generation,attempt=++read;
    checking=true;confirmed=false;reviewed=false;update();
    try {
      const view=await options.readConnections();
      if(!alive || epoch!==generation || attempt!==read || selected!==target?.endpoint_id)return;
      if(!view || view.settings_status!=='ok' || view.process_instance_id!==instance || target.external_change_instance===instance)throw new Error('unavailable');
      const response=await fetch('/api/connections/endpoints?'+new URLSearchParams({endpoint_id:selected}));
      const identity=await response.json();
      if(!alive || epoch!==generation || attempt!==read || selected!==target?.endpoint_id)return;
      if(!response.ok || identity.endpoint_id!==selected || identity.process_instance_id!==instance || identity.settings_revision!==view.settings_revision || current?.settings_revision!==view.settings_revision)throw new Error('unavailable');
      const row=view.endpoints?.find((/** @type {Wire} */ item)=>item.endpoint_id===selected);
      if(identity.status==='deleted'){
        status='deleted';message='目标身份已删除，历史仍保留。';
      } else if(identity.status==='active' && row && identity.endpoint_revision===row.endpoint_revision){
        target={...row,display_name:identity.display_name,settings_revision:view.settings_revision,process_instance_id:instance};
        frozen=null;reviewed=true;status='reviewed';
        message=(row.deletion_blockers || []).length?'当前引用已核对；先到 Models 改指派并取消钉选，再重新核对。':'当前身份、版本与影响已核对；勾选后可确认删除。';
      } else {status='unknown';message='目标身份未找到；没有墓碑证据，不能推断删除成功。';}
    } catch {
      if(alive && epoch===generation && attempt===read)message='当前身份或版本暂时无法安全核对；保留原目标。外部文件冲突需重启后核对。';
    } finally {if(alive && epoch===generation && attempt===read){checking=false;persist();update();}}
  }
  async function submit() {
    if(!alive || !connected || !target || !reviewed || !confirmed || pending || checking || !options.csrf() || target.deletion_blockers?.length)return;
    if(target.process_instance_id!==instance || target.settings_revision!==current?.settings_revision){reviewed=false;confirmed=false;message='实例或设置版本已变化，请重新核对。';update();return;}
    frozen={endpoint_id:target.endpoint_id,endpoint_revision:target.endpoint_revision,settings_revision:target.settings_revision,process_instance_id:instance,save_state:'unknown',application_state:'unknown'};
    const submitted=frozen,epoch=generation,attempt=++sequence;
    const focusRequest=document.activeElement===remove?focus.capture():null;
    pending=true;status='pending';message='正在提交已确认的删除…';confirmed=false;reviewed=false;persist();update();
    try {
      const response=await fetch('/api/connections/endpoints',{method:'POST',headers:{'Content-Type':'application/json','x-agent-alfred-csrf':options.csrf()},body:JSON.stringify({op:'delete',endpoint_id:submitted.endpoint_id,expected_revision:submitted.settings_revision})});
      const result=await response.json();
      if(!alive || epoch!==generation || attempt!==sequence || frozen!==submitted)return;
      if(response.ok && result.endpoint_id===submitted.endpoint_id && result.process_instance_id===instance && result.settings_revision>submitted.settings_revision && result.save_state==='saved') {
        frozen={...submitted,save_state:'saved',application_state:result.application_state};status='deleted';
        message=result.application_state==='applied'?'已确认删除；运行历史和环境文件已保留。':'删除已保存，资源尚未完成清理。';
        // Restore before the Connections redraw hides the submitted action.
        focus.restore(focusRequest,fact);
        if(result.connections)options.onConnections(result.connections);options.onChanged();
      } else if(!response.ok) {
        frozen={...submitted,save_state:result.save_state || 'unknown',application_state:result.application_state || 'unknown'};
        status=result.save_state==='unknown'?'uncertain':result.save_state==='saved'?'unknown':'failed';
        message=`${ERRORS[result.cause || result.code] || '删除未确认，请核对目标身份与保存状态。'} (${result.code}${result.cause?' / '+result.cause:''})`;
        if(result.deletion_blockers)target={...target,deletion_blockers:result.deletion_blockers};
        if(result.cause==='external_change')target={...target,external_change_instance:instance};
        if(result.code==='endpoint_deleted' || result.save_state==='saved')status='unknown';
      } else throw new Error('unknown_identity');
    } catch {
      if(alive && epoch===generation && attempt===sequence){status='unknown';message='删除响应丢失，结果未确认；只读取目标墓碑，不会自动重送。';}
    } finally {
      if(alive && epoch===generation && attempt===sequence){pending=false;persist();update();if(status==='unknown')void reconcile();}
    }
  }
  async function reconcile() {
    if(!alive || !connected || !frozen || pending || checking)return;
    const submitted=frozen,epoch=generation,attempt=++read;checking=true;update();
    try {
      const response=await fetch('/api/connections/endpoints?'+new URLSearchParams({endpoint_id:submitted.endpoint_id}));
      const result=await response.json();
      if(!alive || epoch!==generation || attempt!==read || frozen!==submitted)return;
      if(!response.ok || result.endpoint_id!==submitted.endpoint_id || result.process_instance_id!==instance || result.settings_revision<submitted.settings_revision)throw new Error('unavailable');
      if(result.status==='deleted' && result.settings_revision>submitted.settings_revision && result.endpoint_revision>=submitted.endpoint_revision) {
        frozen={...submitted,save_state:'saved',application_state:result.application_state};status='deleted';
        message=(result.endpoint_revision===submitted.endpoint_revision?'目标身份与版本的墓碑已确认删除。':'目标身份已删除，最后定义版本已有变化；原请求的归因未确认。')+' 运行历史仍保留。'+(result.application_state!=='applied'?' 资源清理尚未确认，请显式重读环境或重启。':'');
        options.onChanged();
      } else if(result.status==='active') {
        message='目标身份仍活动；原请求以后是否完成尚未确认。不会自动重送，需重新核对影响并再次明确确认。';
      } else {message='未找到目标墓碑；不能将缺少端点行当作删除成功。原目标已保留供继续核对。';}
    } catch {
      if(alive && epoch===generation && attempt===read)message='目标墓碑暂时无法核对；结果仍未知，原身份已保留，不会自动删除或重建。';
    } finally {if(alive && epoch===generation && attempt===read){checking=false;persist();update();}}
  }
  update();
  return {
    /** @param {Wire} row */
    open(row) {
      if(pending || checking)return;
      if(frozen && status!=='deleted' && frozen.endpoint_id!==row.endpoint_id){message='先核对原删除目标的结果，再选择其他身份。';update();heading.focus();return;}
      target={...row,display_name:row.definition?.display_name || row.endpoint_id,settings_revision:current?.settings_revision,process_instance_id:instance};
      if(!frozen || status==='deleted'){frozen=null;status='';message='';}
      reviewed=false;confirmed=false;persist();update();heading.focus({preventScroll:true});panel.scrollIntoView({block:'nearest'});
    },
    /** @param {Wire|null} view @param {boolean} online @param {string} processInstance */
    sync(view,online,processInstance) {
      const changed=Boolean(instance && processInstance && instance!==processInstance);
      if(changed || (connected && !online)) {
        generation++;sequence++;read++;pending=false;checking=false;reviewed=false;confirmed=false;autoChecked=false;
        if(frozen && status!=='deleted'){status='unknown';message='连接或实例已变化，原删除结果待核对，不会自动重送。';}
      }
      if(processInstance)instance=processInstance;
      connected=online;if(view)current=view;
      if(target && status!=='deleted' && (target.settings_revision!==current?.settings_revision || target.process_instance_id!==instance)) {
        reviewed=false;confirmed=false;
        if(!frozen)message='设置版本或实例已变化，旧确认已失效；请重新核对删除影响。';
      }
      persist();update();
      if(connected && current && frozen && ['unknown','uncertain'].includes(status) && !autoChecked){autoChecked=true;void reconcile();}
    },
    leaveState:()=>({dirty:confirmed,pending,summary:'删除确认尚未提交；离开会撤销勾选，已提交的删除仍可能完成，冻结身份会保留供核对。'}),
    close(){alive=false;focus.close();generation++;sequence++;read++;confirmed=false;if(status==='pending')status='unknown';persist();},
  };
}
