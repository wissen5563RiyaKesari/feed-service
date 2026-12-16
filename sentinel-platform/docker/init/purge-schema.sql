whenever sqlerror exit failure rollback
set serveroutput on
declare
  unsupported number;
begin
  select count(*) into unsupported from user_objects
    where object_type not in ('TABLE', 'VIEW', 'SEQUENCE', 'SYNONYM', 'TYPE',
                               'TYPE BODY', 'INDEX', 'LOB', 'TRIGGER')
      and object_name not like 'BIN$%';
  if unsupported > 0 then
    raise_application_error(-20001, 'Unsupported schema objects exist; purge aborted');
  end if;
  for obj in (select object_name, object_type from user_objects
              where object_type in ('VIEW', 'TABLE', 'SEQUENCE', 'SYNONYM', 'TYPE')
                and object_name not like 'BIN$%'
              order by case object_type when 'VIEW' then 1 when 'TABLE' then 2
                       when 'SEQUENCE' then 3 when 'SYNONYM' then 4 else 5 end) loop
    execute immediate 'DROP ' || obj.object_type || ' ' ||
      dbms_assert.enquote_name(obj.object_name, false) ||
      case obj.object_type when 'TABLE' then ' CASCADE CONSTRAINTS PURGE'
                           when 'TYPE' then ' FORCE' else '' end;
  end loop;
  execute immediate 'PURGE RECYCLEBIN';
end;
/
exit
