"""Strict model wire schemas derived from the existing canonical domain types.

Schema is a shape boundary, never native evidence or policy authority. Dynamic
action objects are closed against the same commissioned TargetPolicy settings
used by CapacityPolicyValidator. Domain validators remain mandatory afterward.
"""
import math


def strict_schema(schema):
    """Reject open or unspecified schemas before sending a model request."""
    if type(schema) is not dict:raise ValueError('Invalid strict schema')
    allowed={'type','properties','required','additionalProperties','items','anyOf','enum',
        'minItems','maxItems','minimum','maximum','minLength','maxLength'}
    if set(schema)-allowed:raise ValueError('Unsupported local strict-schema keyword')
    if 'anyOf' in schema:
        if not schema['anyOf']:raise ValueError('Empty schema union')
        for branch in schema['anyOf']:strict_schema(branch)
        return
    if schema.get('type')=='object':
        props=schema.get('properties')
        if (type(props) is not dict or schema.get('additionalProperties') is not False
                or set(schema.get('required',[]))!=set(props)):
            raise ValueError('Strict objects require all declared fields and forbid extras')
        for value in props.values():strict_schema(value)
    elif schema.get('type')=='array':strict_schema(schema.get('items'))
    elif schema.get('type') not in {'string','number','integer','boolean','null'}:
        raise ValueError('Unsupported strict schema type')


class SchemaMismatch(ValueError):
    def __init__(self,path='root',reason='schema_union'):
        super().__init__('structured_output_schema_mismatch')
        self.path=path[:256]
        self.reason=reason


def validate(value,schema,path='root'):
    """Validate the API subset locally too; paths expose indices, never values."""
    if 'anyOf' in schema:
        failures=[]
        for option in schema['anyOf']:
            try:validate(value,option,path);return
            except SchemaMismatch as error:failures.append(error)
        # Keep an index-only path into the closest closed branch, never a
        # model-supplied property name or value. Acceptance remains anyOf.
        raise max(failures,key=lambda error:len(error.path)) if failures else SchemaMismatch(path)
    kind=schema.get('type')
    good={'object':type(value) is dict,'array':type(value) is list,'string':type(value) is str,
        'number':type(value) in (int,float),'integer':type(value) is int,
        'boolean':type(value) is bool,'null':value is None}.get(kind,False)
    if not good:raise SchemaMismatch(path,'type')
    if 'enum' in schema and not any(value==item and (type(value) is type(item)
            or type(value) in (int,float) and type(item) in (int,float)) for item in schema['enum']):
        raise SchemaMismatch(path,'enum')
    if kind=='object':
        if set(value)!=set(schema['properties']):raise SchemaMismatch(path,'object_fields')
        for i,(name,child) in enumerate(schema['properties'].items()):validate(value[name],child,f'{path}.field[{i}]')
    if kind=='array':
        if not schema.get('minItems',0)<=len(value)<=schema.get('maxItems',100000):raise SchemaMismatch(path,'array_size')
        for i,item in enumerate(value):validate(item,schema['items'],f'{path}.item[{i}]')
    if kind in ('number','integer'):
        if not math.isfinite(value) or not schema.get('minimum',-math.inf)<=value<=schema.get('maximum',math.inf):
            raise SchemaMismatch(path,'numeric_range')
    if kind=='string' and not schema.get('minLength',0)<=len(value)<=schema.get('maxLength',1000000):
        raise SchemaMismatch(path,'string_length')
