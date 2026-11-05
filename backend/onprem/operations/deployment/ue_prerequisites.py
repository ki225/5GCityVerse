"""Read-only checks of the actual typed FreeRAN Pod compiler's dependencies."""
import base64
import json
import os
from pathlib import Path
import stat


def validate_templates(templates,read_object,host_stat):
    cache={};images=set();commands=0
    def resource(kind,name):
        key=(kind,name)
        if key not in cache:
            try:cache[key]=read_object(kind,name)
            except Exception:
                raise RuntimeError('UE template dependency unavailable: '+kind+'/'+name) from None
        value=cache[key]
        if not isinstance(value,dict) or value.get('metadata',{}).get('name')!=name:
            raise RuntimeError('UE template dependency is absent or changed')
        return value
    for template in templates:
        spec=template['spec'];volumes={v['name']:v for v in spec.get('volumes',[])}
        for volume in volumes.values():
            for field,kind,namekey,datakeys in [('secret','secret','secretName',('data',)),('configMap','configmap','name',('data','binaryData'))]:
                if field not in volume:continue
                ref=volume[field];value=resource(kind,ref[namekey]);keys=set().union(*(value.get(k,{}) for k in datakeys))
                wanted={item['key'] for item in ref.get('items',[])}
                if volume['name']=='credentials':wanted.add('groups.json')
                if not wanted<=keys:raise RuntimeError('UE volume dependency lacks required keys')
            if 'hostPath' in volume:
                ref=volume['hostPath'];mode=host_stat(ref['path']).st_mode
                if ref.get('type')!='CharDevice' or not stat.S_ISCHR(mode):
                    raise RuntimeError('UE host device prerequisite differs')
            if not any(k in volume for k in ('secret','configMap','hostPath','emptyDir')):
                raise RuntimeError('UE template has an unchecked volume type')
        for container in [*spec.get('initContainers',[]),*spec.get('containers',[])]:
            image=container.get('image','')
            if '@sha256:' not in image:raise RuntimeError('UE prerequisite image is not pinned')
            images.add(image)
            if not container.get('command'):raise RuntimeError('UE template command is missing')
            commands+=1
            if any(m['name'] not in volumes for m in container.get('volumeMounts',[])):
                raise RuntimeError('UE template mount has no volume')
            for item in container.get('env',[]):
                for field,kind in (('secretKeyRef','secret'),('configMapKeyRef','configmap')):
                    ref=item.get('valueFrom',{}).get(field)
                    if ref and ref['key'] not in resource(kind,ref['name']).get('data',{}):
                        raise RuntimeError('UE environment dependency lacks required key')
                if item.get('name')=='GNB_HOST':resource('service',item['value'])
    return {'templates':len(templates),'dependencies':len(cache),'pinned_images':len(images),'commands':commands,'read_only':True}


def main():
    from backend.onprem.runtime.kubeadm import configured_driver
    from backend.onprem.runtime.current_launch import current_device_launch_contract
    from backend.onprem.runtime.device_sessions import DeviceAllocation
    driver=configured_driver();launch=current_device_launch_contract(driver)
    templates=[]
    for index,(name,sessions) in enumerate(launch.device_sessions):
        device=DeviceAllocation('prerequisite-only','imsi-208930100000001',0,name,'cityverse-onprem',sessions)
        templates.append(driver.pod_manifest(1,index,{'device':device.to_dict()}))
    def read(kind,name):return driver.kubectl('get',kind,name,'-o','json')
    report=validate_templates(templates,read,os.stat)
    actual=read('secret','cityverse-ue-credentials')
    try:groups=json.loads(base64.b64decode(actual['data']['groups.json'],validate=True))
    except (KeyError,TypeError,ValueError):raise RuntimeError('UE mounted credentials have invalid schema') from None
    expected=json.loads(Path(os.environ['CITYVERSE_ONPREM_CREDENTIALS_FILE']).read_text())
    if groups!=expected:raise RuntimeError('UE mounted credentials differ from the native subscriber reader')
    print(json.dumps(report))


if __name__=='__main__':main()
