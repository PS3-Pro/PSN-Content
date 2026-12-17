'use strict';

// The socket identity is authoritative; the client never supplies an account ID.
// UPDATE compares the exact hash verified above and publishes a credential-change
// notification in the same database transaction, without transmitting credentials.
const SELECT_SQL = `SELECT data->>'passwordHash' AS "passwordHash",
  data->>'passwordResetRequired' AS "resetRequired"
  FROM users WHERE name=$1`;
const UPDATE_SQL = `WITH changed AS (
  UPDATE users SET data = (data - 'password') ||
    jsonb_build_object('passwordHash',$3::text)
  WHERE name=$1 AND data->>'passwordHash'=$2
    AND COALESCE(data->>'passwordResetRequired','false') <> 'true'
    AND COALESCE(data->>'banned','false') <> 'true'
  RETURNING name
) SELECT name, pg_notify('profile_sync',$4::text) FROM changed`;

function validateNewPassword(password, name) {
  return typeof password === 'string' && password.length <= 32 &&
    password.length >= 4 && Buffer.byteLength(password,'utf8') <= 72 &&
    password === password.trim() &&
    password.toLowerCase() !== name.toLowerCase();
}

function createChangePasswordHandler({bcrypt, queryDbWithRetry, runSerializedUserRowMutation,
  takeAuthAttempt, finishAuthAttempt, disconnectUserSessions, instanceId}) {
  return async function changePassword(socket, data, callback) {
    const reply = typeof callback === 'function' ? callback : () => {};
    const name = socket.userName;
    const authenticated = () => typeof name === 'string' && !!name &&
      socket.connected && socket.userName === name && !socket.__sessionRevoked && !socket.__passwordResetRevoked;
    if (!authenticated()) return reply({success:false,message:'Sign in before changing your password.'});
    const current = data?.currentPassword, next = data?.newPassword;
    if (typeof current !== 'string' || !current || current.length > 256 ||
        !validateNewPassword(next,name) || current === next) {
      return reply({success:false,message:'Enter your current password and a different new password of 4–32 characters, different from your Online ID. Some non-ASCII passwords may exceed the supported byte limit.'});
    }
    // Share the existing per-account and global bcrypt concurrency limit with sign-in.
    if (!takeAuthAttempt(socket,name)) return reply({success:false,message:'Too many attempts. Please try again shortly.'});
    let changed = false, attemptedWrite = false, uncertain = false;
    try {
      const record = (await queryDbWithRetry(SELECT_SQL,[name],{attempts:1,label:'PASSWORD CHANGE LOOKUP',readOnly:true})).rows[0];
      if (!record?.passwordHash || record.resetRequired === 'true' || !authenticated())
        return reply({success:false,message:'Account state changed. Sign in again.'});
      if (!await bcrypt.compare(current,record.passwordHash))
        return reply({success:false,message:'Incorrect current password.'});
      if (!authenticated()) return reply({success:false,message:'Your session has ended.'});
      const nextHash = await bcrypt.hash(next,10);
      if (!authenticated()) return reply({success:false,message:'Your session has ended.'});
      const notice = JSON.stringify({name,instanceId,changes:{passwordChanged:true}});
      const result = await runSerializedUserRowMutation(name, () => {
        if (!authenticated()) return {rows:[]};
        attemptedWrite = true;
        return queryDbWithRetry(UPDATE_SQL,[name,record.passwordHash,nextHash,notice],{attempts:1,label:'PASSWORD CHANGE'});
      });
      if (!result.rows.length) return reply({success:false,message:'Account state changed. Sign in again.'});
      changed = true;
      return reply({success:true});
    } catch (_) {
      uncertain = attemptedWrite && !changed;
      // Don't log driver exceptions that might contain bound parameters.
      return reply({success:false,message:'The server could not confirm the password change. Sign in again to check.'});
    } finally {
      finishAuthAttempt(socket);
      if (changed || uncertain) disconnectUserSessions(name,'password_changed',{targetName:name,uncertain});
    }
  };
}
module.exports = {createChangePasswordHandler,validateNewPassword,SELECT_SQL,UPDATE_SQL};
