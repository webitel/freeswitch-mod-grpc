#include "mod_grpc.h"

#include <array>
#include <charconv>
#include <cstdint>
#include <iostream>
#include <system_error>
#include <thread>
#include <memory>
#include <string>

#include <grpcpp/grpcpp.h>
#include <grpc/support/log.h>
#include <grpcpp/channel.h>
#include <grpcpp/client_context.h>
#include <grpcpp/create_channel.h>
#include <numeric>
#include "generated/fs.grpc.pb.h"
#include "generated/stream.grpc.pb.h"

#include "Cluster.h"
#include "switch_core.h"
#include <cmath>

#define BUG_STREAM_NAME "wbt_amd"
#define MODEL_RATE 8000
#define AMD_EVENT_NAME "amd::info"
#define AMD_EXECUTE_VARIABLE "amd_on_positive"

using namespace std;


using grpc::Server;
using grpc::ServerAsyncResponseWriter;
using grpc::ClientAsyncResponseReader;
using grpc::ServerBuilder;
using grpc::ServerContext;
using grpc::ServerCompletionQueue;
using grpc::Status;
using grpc::StatusCode;

namespace mod_grpc {
    void clearVoiceBotCache() {
        std::lock_guard<std::mutex> lock(cacheMutex);

        for (auto const &x: voiceBotCache) {
            auto cli = x.second.get();
            delete cli;
        }

        voiceBotCache.clear();
    }

    std::shared_ptr<VoiceBotHub> getVoiceBotClient(const std::string &conn) { {
            std::lock_guard<std::mutex> lock(cacheMutex);
            auto it = voiceBotCache.find(conn);
            if (it != voiceBotCache.end()) {
                switch_log_printf(SWITCH_CHANNEL_LOG, SWITCH_LOG_INFO, "voicebot %s use cached channel\n",
                                  conn.c_str());
                return it->second;
            }
        }

        if (conn.empty()) {
            return nullptr;
        }

        try {
            auto channel = grpc::CreateChannel(conn, grpc::InsecureChannelCredentials());
            if (!channel->WaitForConnected(std::chrono::system_clock::now() +
                                           std::chrono::milliseconds(1000))) {
                switch_log_printf(SWITCH_CHANNEL_LOG, SWITCH_LOG_ERROR, "create voice bot connection %s, error: %s\n",
                                  conn.c_str(), "conection refused");
                return nullptr;
            }

            auto client = std::shared_ptr<VoiceBotHub>(new VoiceBotHub(channel)); {
                std::lock_guard<std::mutex> lock(cacheMutex);
                voiceBotCache[conn] = client;
            }
            switch_log_printf(SWITCH_CHANNEL_LOG, SWITCH_LOG_INFO, "created voice bot connection %s\n",
                              conn.c_str());

            return client;
        } catch (std::exception &ex) {
            switch_log_printf(SWITCH_CHANNEL_LOG, SWITCH_LOG_ERROR, "create voice bot connection error: %s\n",
                              ex.what());
        } catch (...) {
            // Exceptions must not propogate to C caller
            switch_log_printf(SWITCH_CHANNEL_LOG, SWITCH_LOG_ERROR,
                              "create voice bot connection error: unknow\n");
        }

        return nullptr;
    }


    Status ApiServiceImpl::Originate(ServerContext *ctx, const fs::OriginateRequest *request,
                                     fs::OriginateResponse *reply) {
        switch_channel_t *caller_channel;
        switch_event_t *var_event = NULL;
        switch_core_session_t *caller_session = nullptr;
        uint32_t timeout = 60;
        switch_call_cause_t cause = SWITCH_CAUSE_NORMAL_CLEARING;
        const char *dp, *context;
        const char *separator;

        if (request->timeout()) {
            timeout = static_cast<uint32_t>(request->timeout());
        }

        if (!request->endpoints_size()) {
            //err
        }

        context = request->context().c_str();
        if (!context) {
            context = "default";
        }

        dp = request->dialplan().c_str();
        if (!dp) {
            dp = "XML";
        }

        switch (request->strategy()) {
            case fs::OriginateRequest_Strategy_FAILOVER:
                separator = "|";
                break;
            case fs::OriginateRequest_Strategy_MULTIPLE:
                separator = ":_:";
                break;
            default:
                separator = ",";
                break;
        }

        std::stringstream aleg;

        for (int i = 0; i < request->endpoints().size(); ++i) {
            if (i != 0)
                aleg << separator;
            aleg << request->endpoints()[i];
        }

        if (switch_event_create_plain(&var_event, SWITCH_EVENT_CHANNEL_DATA) != SWITCH_STATUS_SUCCESS) {
            std::string msg("Can't create variable event");
            return Status(StatusCode::INTERNAL, msg);
        }
        switch_event_add_header_string(var_event, SWITCH_STACK_BOTTOM, "wbt_originate", "true");
        if (request->variables_size() > 0) {
            for (const auto &kv: request->variables()) {
                switch_event_add_header_string(var_event, SWITCH_STACK_BOTTOM, kv.first.c_str(), kv.second.c_str());
            }
        }

        switch_log_printf(SWITCH_CHANNEL_LOG, SWITCH_LOG_DEBUG, "originate: %s\n", aleg.str().c_str());

        // todo check version
        if (switch_ivr_originate(nullptr, &caller_session, &cause, aleg.str().c_str(), timeout, nullptr,
                                 request->callername().c_str(), request->callernumber().c_str(), nullptr, var_event,
                                 SOF_NONE, nullptr, nullptr) != SWITCH_STATUS_SUCCESS
            || !caller_session) {
            reply->mutable_error()->set_type(fs::ErrorExecute_Type_ERROR);
            reply->mutable_error()->set_message(switch_channel_cause2str(cause));
            reply->set_error_code(static_cast<::google::protobuf::int32>(cause));

            switch_log_printf(SWITCH_CHANNEL_LOG, SWITCH_LOG_WARNING, "Originate error %s [cs %d]\n",
                              switch_channel_cause2str(cause), caller_session ? 1 : 0);
            goto done;
        }

        caller_channel = switch_core_session_get_channel(caller_session);
        switch_channel_set_variable(caller_channel, GRPC_SUCCESS_ORIGINATE, "true");

        if (!request->extensions().empty()) {
            switch_caller_extension_t *extension = nullptr;
            switch_core_session_reset(caller_session, SWITCH_TRUE, SWITCH_TRUE);
            switch_channel_clear_flag(caller_channel, CF_ORIGINATING);

            /* clear all state handlers */
            switch_channel_clear_state_handler(caller_channel, NULL);

            if ((extension = switch_caller_extension_new(caller_session,
                                                         request->callername().c_str(),
                                                         request->callernumber().c_str())) == 0) {
                switch_log_printf(SWITCH_CHANNEL_LOG, SWITCH_LOG_CRIT, "Memory Error!\n");
                abort();
            }

            for (const auto &ex: request->extensions()) {
                switch_caller_extension_add_application(caller_session, extension,
                                                        ex.appname().c_str(),
                                                        ex.args().c_str());
            }

            switch_channel_set_caller_extension(caller_channel, extension);
            switch_channel_set_state(caller_channel, CS_RESET);
            switch_channel_wait_for_state(caller_channel, nullptr, CS_RESET);
            switch_channel_set_state(caller_channel, CS_EXECUTE);
        } else {
            switch_ivr_session_transfer(caller_session, request->destination().c_str(), dp, context);
        }

        reply->set_uuid(switch_core_session_get_uuid(caller_session));
        if (caller_session && !request->check_id().empty()) {
            switch_core_session_t *check_session = switch_core_session_locate(request->check_id().c_str());
            bool hangup = !check_session;
            if (check_session) {
                switch_channel_t *check_channel = switch_core_session_get_channel(check_session);
                hangup = !switch_channel_ready(check_channel);
                switch_core_session_rwunlock(check_session);
            }

            if (hangup) {
                switch_channel_hangup(caller_channel, SWITCH_CAUSE_ORIGINATOR_CANCEL);
                switch_log_printf(SWITCH_CHANNEL_LOG, SWITCH_LOG_WARNING, "Originate error, not found check id %s\n",
                                  request->check_id().c_str());
            }
        }

        switch_core_session_rwunlock(caller_session);

    done:
        if (var_event) {
            switch_event_destroy(&var_event);
        }
        return Status::OK;
    }

    Status ApiServiceImpl::Execute(ServerContext *context, const fs::ExecuteRequest *request,
                                   fs::ExecuteResponse *reply) {
        switch_stream_handle_t stream = {0};

        switch_log_printf(SWITCH_CHANNEL_LOG, SWITCH_LOG_DEBUG, "Receive execute cmd: %s [%s]\n",
                          request->command().c_str(), request->args().c_str());


        if (request->command().length() <= 3) {
            std::string msg("Length of `Command` cannot be less than 3 characters");
            return Status(StatusCode::INVALID_ARGUMENT, msg);
        }

        SWITCH_STANDARD_STREAM(stream);

        if (switch_api_execute(request->command().c_str(), request->args().c_str(), nullptr, &stream) ==
            SWITCH_STATUS_FALSE) {
            std::string msg("Command cannot be execute");
            return Status(StatusCode::INTERNAL, msg);
        } else if (stream.data) {
            auto result = std::string((const char *) stream.data);

            if (!result.compare(0, 4, "-ERR")) {
                reply->mutable_error()->set_type(fs::ErrorExecute_Type_ERROR);
                reply->mutable_error()->set_message(result.substr(4));
            } else if (!result.compare(0, 6, "-USAGE")) {
                reply->mutable_error()->set_type(fs::ErrorExecute_Type_USAGE);
                reply->mutable_error()->set_message(result.substr(6));
            } else {
                reply->set_data(result);
            }
        } else {
            reply->set_data("todo: empty response");
        }
        switch_safe_free(stream.data);
        return Status::OK;
    }

    Status ApiServiceImpl::SetVariables(ServerContext *context, const fs::SetVariablesRequest *request,
                                        fs::SetVariablesResponse *reply) {
        switch_core_session_t *psession = nullptr;

        if (request->uuid().empty() || request->variables().empty()) {
            std::string msg("uuid or variables is required");
            return Status(StatusCode::INVALID_ARGUMENT, msg);
        }

        if ((psession = switch_core_session_locate(request->uuid().c_str()))) {
            switch_channel_t *channel = switch_core_session_get_channel(psession);

            for (const auto &kv: request->variables()) {
                switch_channel_set_variable(channel, kv.first.c_str(), kv.second.c_str());
            }
            switch_core_session_rwunlock(psession);
        } else {
            reply->mutable_error()->set_type(fs::ErrorExecute_Type_ERROR);
            reply->mutable_error()->set_message("no such channel");
        }

        return Status::OK;
    }

    // TODO cleanup
    Status ApiServiceImpl::Bridge(ServerContext *context, const fs::BridgeRequest *request,
                                  fs::BridgeResponse *reply) {
        int bridged = 1;

        switch_log_printf(SWITCH_CHANNEL_LOG, SWITCH_LOG_DEBUG, "receive bridge %s to %s\n",
                          request->leg_a_id().c_str(), request->leg_b_id().c_str());

        switch_core_session_t *asession;
        asession = switch_core_session_locate(request->leg_a_id().c_str());
        if (asession) {
            switch_core_session_flush_private_events(asession);
            switch_channel_t *channel = switch_core_session_get_channel(asession);
            if (switch_channel_test_flag(channel, CF_BROADCAST)) {
                switch_channel_stop_broadcast(channel);
            } else {
                switch_channel_set_flag_value(channel, CF_BREAK, 2);
            }

            //            int cnt = 0;
            //            while (switch_channel_ready(channel) && cnt < 10 && (switch_channel_test_flag(channel, CF_ORIGINATING)) ) {
            //                switch_log_printf(SWITCH_CHANNEL_SESSION_LOG(session), SWITCH_LOG_ERROR, "waiting for done originate\n");
            //                switch_ivr_sleep(session, 30, SWITCH_TRUE, NULL);
            //                cnt++;
            //            }
            //
            switch_core_session_rwunlock(asession);
        } else {
            switch_log_printf(SWITCH_CHANNEL_LOG, SWITCH_LOG_ERROR, "bridge %s to %s error: not found A\n",
                              request->leg_a_id().c_str(), request->leg_b_id().c_str());
            reply->mutable_error()->set_message("not found A leg");
            return Status::OK;
        }

        if (bridged && switch_ivr_uuid_bridge(request->leg_a_id().c_str(), request->leg_b_id().c_str()) !=
            SWITCH_STATUS_SUCCESS) {
            bridged = 0;
        }

        if (bridged) {
            switch_core_session_t *session;
            session = switch_core_session_locate(request->leg_b_id().c_str());
            if (session) {
                switch_channel_t *channel = switch_core_session_get_channel(session);
                if (switch_channel_wait_for_flag(channel, CF_BRIDGED, SWITCH_TRUE, 3000, nullptr) !=
                    SWITCH_STATUS_SUCCESS) {
                    bridged = 0;
                }

                // TODO Meeting ? test
                if (true or switch_channel_get_variable(channel, "variable_sip_h_X-Webitel-Meeting")) {
                    switch_core_session_request_video_refresh(session);
                    switch_core_media_gen_key_frame(session);

                    switch_log_printf(SWITCH_CHANNEL_LOG, SWITCH_LOG_DEBUG, "refresh bridge video %s && %s\n",
                                      request->leg_a_id().c_str(), request->leg_b_id().c_str());

                    switch_core_session_t *bsession_a = switch_core_session_locate(request->leg_a_id().c_str());
                    if (bsession_a) {
                        switch_core_session_request_video_refresh(bsession_a);
                        switch_core_media_gen_key_frame(bsession_a);
                        switch_core_session_rwunlock(bsession_a);
                    }
                }

                switch_core_session_rwunlock(session);
            } else {
                bridged = 0;
            }
        }

        if (!bridged) {
            reply->mutable_error()->set_message("unknown bridge error");
        }

        return Status::OK;
    }

    Status ApiServiceImpl::Hangup(ServerContext *context, const fs::HangupRequest *request,
                                  fs::HangupResponse *reply) {
        switch_call_cause_t cause = SWITCH_CAUSE_NORMAL_CLEARING;
        switch_core_session_t *session;

        switch_log_printf(SWITCH_CHANNEL_LOG, SWITCH_LOG_DEBUG, "Receive hangup %s [%s]\n",
                          request->uuid().c_str(), request->cause().c_str());

        if (!request->cause().empty()) {
            cause = switch_channel_str2cause(request->cause().c_str());
        }

        if (zstr(request->uuid().c_str()) || !(session = switch_core_session_locate(request->uuid().c_str()))) {
            reply->mutable_error()->set_message("No such channel!");
            reply->mutable_error()->set_type(fs::ErrorExecute_Type_ERROR);
        } else {
            switch_channel_t *channel = switch_core_session_get_channel(session);
            for (const auto &kv: request->variables()) {
                switch_channel_set_variable(channel, kv.first.c_str(), kv.second.c_str());

                switch_log_printf(SWITCH_CHANNEL_LOG, SWITCH_LOG_DEBUG, "Set hangup var %s [%s = %s]\n",
                                  request->uuid().c_str(), kv.first.c_str(), kv.second.c_str());
            }

            if (request->reporting()) {
                switch_channel_set_variable(channel, "cc_reporting_at", std::to_string(unixTimestamp()).c_str());
            }

            switch_channel_set_variable(channel, "grpc_send_hangup", "1");

            switch_core_session_rwunlock(session);
            switch_channel_hangup(channel, cause);
        }

        return Status::OK;
    }

    Status ApiServiceImpl::HangupMatchingVars(ServerContext *context, const fs::HangupMatchingVarsReqeust *request,
                                              fs::HangupMatchingVarsResponse *reply) {
        switch_call_cause_t cause = SWITCH_CAUSE_MANAGER_REQUEST;
        switch_event_t *vars = nullptr;
        uint32_t count = 0;

        if (request->variables().empty()) {
            std::string msg("variables is required");
            return Status(StatusCode::INVALID_ARGUMENT, msg);
        }

        if (!request->cause().empty()) {
            cause = switch_channel_str2cause(request->cause().c_str());
        }

        switch_log_printf(SWITCH_CHANNEL_LOG, SWITCH_LOG_DEBUG, "Receive hangup matching variables request\n");

        switch_event_create(&vars, SWITCH_EVENT_CLONE);

        for (const auto &kv: request->variables()) {
            switch_event_add_header_string(vars, SWITCH_STACK_BOTTOM, kv.first.c_str(), kv.second.c_str());
        }

        count = switch_core_session_hupall_matching_vars_ans(vars, cause,
                                                             static_cast<switch_hup_type_t>(SHT_UNANSWERED |
                                                                 SHT_ANSWERED));
        reply->set_count(count);

        if (vars) {
            switch_event_destroy(&vars);
        }
        return Status::OK;
    }

    Status ApiServiceImpl::Queue(ServerContext *context, const fs::QueueRequest *request, fs::QueueResponse *reply) {
        switch_core_session_t *psession = nullptr;
        if ((psession = switch_core_session_force_locate(request->id().c_str()))) {
            switch_media_flag_t flags = SMF_ECHO_ALEG;
            switch_channel_t *channel = switch_core_session_get_channel(psession);

            if (!switch_channel_up(channel)) {
                switch_core_session_rwunlock(psession);
                return Status::CANCELLED;
            }

            if (!request->playback_file().empty()) {
                flags |= SMF_PRIORITY; // FIXME add parameter
                flags |= SMF_LOOP;

                auto ivrBroadcastStatus = switch_ivr_broadcast(request->id().c_str(), request->playback_file().c_str(),
                                                               flags);
                if (ivrBroadcastStatus != SWITCH_STATUS_SUCCESS) {
                    switch_core_session_rwunlock(psession);
                    return Status::CANCELLED;
                }
            }

            if (!request->variables().empty()) {
                for (const auto &kv: request->variables()) {
                    switch_channel_set_variable_var_check(channel, kv.first.c_str(), kv.second.c_str(), SWITCH_FALSE);
                }
            }

            switch_core_session_rwunlock(psession);
        } else {
            reply->mutable_error()->set_message("No such channel!");
            reply->mutable_error()->set_type(fs::ErrorExecute_Type_ERROR);
            return Status::CANCELLED;
        }

        return Status::OK;
    }

    Status ApiServiceImpl::HangupMany(ServerContext *context, const fs::HangupManyRequest *request,
                                      fs::HangupManyResponse *reply) {
        switch_call_cause_t cause = SWITCH_CAUSE_NORMAL_CLEARING;

        if (!request->cause().empty()) {
            cause = switch_channel_str2cause(request->cause().c_str());
        }

        for (const auto &id: request->id()) {
            switch_core_session_t *session;

            if (!id.empty() && (session = switch_core_session_locate(id.c_str()))) {
                switch_channel_t *channel = switch_core_session_get_channel(session);
                switch_channel_set_variable(channel, "grpc_send_hangup", "1");

                switch_channel_hangup(channel, cause);
                switch_core_session_rwunlock(session);

                reply->add_id(id);
            }
        }

        return Status::OK;
    }

    Status ApiServiceImpl::Hold(ServerContext *context, const fs::HoldRequest *request, fs::HoldResponse *reply) {
        for (const auto &id: request->id()) {
            switch_core_session_t *session;

            if (!id.empty() && (session = switch_core_session_locate(id.c_str()))) {
                if (!switch_channel_test_flag(switch_core_session_get_channel(session), CF_PROTO_HOLD)) {
                    switch_log_printf(SWITCH_CHANNEL_LOG, SWITCH_LOG_DEBUG, "Receive Hold request %s\n", id.c_str());
                    switch_core_media_toggle_hold(session, 1);
                    reply->add_id(id);
                }

                switch_core_session_rwunlock(session);
            }
        }

        return Status::OK;
    }

    Status ApiServiceImpl::UnHold(ServerContext *context, const fs::UnHoldRequest *request, fs::UnHoldResponse *reply) {
        for (const auto &id: request->id()) {
            switch_core_session_t *session;

            if (!id.empty() && (session = switch_core_session_locate(id.c_str()))) {
                if (switch_channel_test_flag(switch_core_session_get_channel(session), CF_PROTO_HOLD)) {
                    switch_log_printf(SWITCH_CHANNEL_LOG, SWITCH_LOG_DEBUG, "Receive UnHold request %s\n", id.c_str());
                    switch_core_media_toggle_hold(session, 0);
                    reply->add_id(id);
                }

                switch_core_session_rwunlock(session);
            }
        }

        return Status::OK;
    }

    Status ApiServiceImpl::BridgeCall(ServerContext *context, const fs::BridgeCallRequest *request,
                                      fs::BridgeCallResponse *reply) {
        switch_status_t status = SWITCH_STATUS_TERM;
        switch_core_session_t *leg_a_s = nullptr, *leg_b_s = nullptr;
        switch_channel_t *chan_a_s = nullptr, *chan_b_s = nullptr;

        const char *cc_to_agent_id = nullptr;
        const char *cc_from_attempt_id = nullptr;
        const char *cc_to_attempt_id = nullptr;
        const char *pa = nullptr;
        const char *pb = nullptr;

        if (request->leg_a_id().empty() || request->leg_b_id().empty()) {
            std::string msg("leg_a_id or leg_b_id is required");
            return Status(StatusCode::INVALID_ARGUMENT, msg);
        }

        switch_log_printf(SWITCH_CHANNEL_LOG, SWITCH_LOG_DEBUG, "Receive bridgeCall request %s & %s\n",
                          request->leg_a_id().c_str(), request->leg_b_id().c_str());

        leg_a_s = switch_core_session_locate(request->leg_a_id().c_str());
        leg_b_s = switch_core_session_locate(request->leg_b_id().c_str());

        if (leg_a_s) {
            chan_a_s = switch_core_session_get_channel(leg_a_s);
        }

        if (leg_b_s) {
            chan_b_s = switch_core_session_get_channel(leg_b_s);
        }

        if (chan_a_s) {
            pa = switch_channel_get_partner_uuid(chan_a_s);
        }

        if (chan_b_s) {
            pb = switch_channel_get_partner_uuid(chan_b_s);
        }

        if (leg_a_s && leg_b_s && chan_a_s && chan_b_s && pa && pb
            && switch_channel_test_flag(chan_a_s, CF_BRIDGED) && switch_channel_test_flag(chan_b_s, CF_BRIDGED)) {
            const char *contact_id;

            if (switch_channel_get_partner_uuid(chan_a_s)) {
                switch_channel_set_variable_partner(chan_a_s, "wbt_transfer_from", request->leg_b_id().c_str());

                cc_to_agent_id = switch_channel_get_variable_dup(chan_a_s, "cc_agent_id", SWITCH_FALSE, -1);
                cc_from_attempt_id = switch_channel_get_variable_dup(chan_a_s, "cc_attempt_id", SWITCH_FALSE, -1);
                contact_id = switch_channel_get_variable_partner(chan_b_s, "wbt_contact_id");

                if (!contact_id) {
                    contact_id = switch_channel_get_variable_partner(chan_a_s, "wbt_contact_id");
                }
            }

            auto disable_transfer_form = switch_false(
                switch_channel_get_variable_partner(chan_a_s, "wbt_transfer_form"));

            if (!disable_transfer_form && cc_to_agent_id) {
                switch_channel_set_variable_partner(chan_b_s, "wbt_transfer_to_agent", cc_to_agent_id);
            }
            if (contact_id) {
                switch_channel_set_variable(chan_a_s, "wbt_contact_id", contact_id);
                switch_channel_set_variable_partner(chan_b_s, "wbt_contact_id", contact_id);
            }

            if (cc_from_attempt_id) {
                switch_channel_set_variable_partner(chan_b_s, "wbt_transfer_from_attempt", cc_from_attempt_id);
            }

            switch_channel_set_variable_partner(chan_b_s, "wbt_transfer_to", request->leg_a_id().c_str());

            if (!disable_transfer_form && cc_from_attempt_id &&
                (cc_to_attempt_id = switch_channel_get_variable_partner(chan_b_s, "cc_attempt_id"))) {
                switch_channel_set_variable_partner(chan_a_s, "wbt_transfer_to_attempt",
                                                    std::string(cc_to_attempt_id).c_str());
            }

            if (!switch_channel_down(chan_a_s) && !switch_core_media_bug_count(leg_a_s, "session_record") &&
                switch_true(switch_channel_get_variable_partner(chan_a_s, "recording_follow_transfer")) &&
                !switch_core_media_bug_count(leg_b_s, "session_record")) {
                auto pas = switch_core_session_locate(pa);
                if (pas) {
                    switch_ivr_transfer_recordings(pas, leg_a_s);
                    switch_log_printf(SWITCH_CHANNEL_LOG, SWITCH_LOG_NOTICE, "Transfer record from (%s) to (%s)\n",
                                      switch_core_session_get_name(pas), switch_core_session_get_name(leg_a_s));
                    switch_core_session_rwunlock(pas);
                }
            }

            if (!request->variables().empty()) {
                for (const auto &kv: request->variables()) {
                    switch_channel_set_variable_var_check(chan_b_s, kv.first.c_str(), kv.second.c_str(), SWITCH_FALSE);
                    switch_channel_set_variable_var_check(chan_a_s, kv.first.c_str(), kv.second.c_str(), SWITCH_FALSE);
                }
            }

            if ((status = switch_ivr_uuid_bridge(request->leg_a_id().c_str(), request->leg_b_id().c_str())) !=
                SWITCH_STATUS_SUCCESS) {
                // todo clean variables - transfer fail && rollback transfer recordings
            } else {
                reply->set_uuid(request->leg_b_id());
            }
        }

        if (leg_a_s) {
            switch_core_session_rwunlock(leg_a_s);
        }

        if (leg_b_s) {
            switch_core_session_rwunlock(leg_b_s);
        }

        if (status != SWITCH_STATUS_SUCCESS) {
            reply->mutable_error()->set_type(fs::ErrorExecute_Type_ERROR);
            reply->mutable_error()->set_message("Invalid id");
        }

        return Status::OK;
    }

    Status ApiServiceImpl::StopPlayback(ServerContext *context, const fs::StopPlaybackRequest *request,
                                        fs::StopPlaybackResponse *reply) {
        switch_core_session_t *session;

        if (!request->id().empty() && (session = switch_core_session_locate(request->id().c_str()))) {
            switch_channel_t *channel = switch_core_session_get_channel(session);
            //            switch_channel_clear_flag(channel, CF_HOLD);
            if (switch_channel_test_flag(channel, CF_BROADCAST)) {
                switch_channel_stop_broadcast(channel);
                switch_channel_wait_for_flag(channel, CF_BROADCAST, SWITCH_FALSE, 5000, NULL);
            }

            switch_log_printf(SWITCH_CHANNEL_LOG, SWITCH_LOG_DEBUG, "executed stop_playback\n");
            switch_core_session_rwunlock(session);
        }

        return Status::OK;
    }

    Status ApiServiceImpl::SetProfileVar(ServerContext *context, const fs::SetProfileVarRequest *request,
                                         fs::SetProfileVarResponse *reply) {
        switch_core_session_t *session;
        if (!request->id().empty() && (session = switch_core_session_locate(request->id().c_str()))) {
            switch_channel_t *channel = switch_core_session_get_channel(session);
            if (request->variables_size() > 0) {
                for (const auto &kv: request->variables()) {
                    switch_channel_set_profile_var(channel, kv.first.c_str(), kv.second.c_str());
                }
            }
            switch_core_session_rwunlock(session);
        } else {
            return Status::CANCELLED;
        }

        return Status::OK;
    }

    Status ApiServiceImpl::ConfirmPush(ServerContext *context, const fs::ConfirmPushRequest *request,
                                       fs::ConfirmPushResponse *reply) {
        if (request->id().empty()) {
            reply->mutable_error()->set_type(fs::ErrorExecute_Type_ERROR);
            reply->mutable_error()->set_message("bad request: no call id");
            return Status::OK;
        }

        switch_core_session_t *session;
        session = switch_core_session_locate(request->id().c_str());
        if (session) {
            switch_channel_t *channel = switch_core_session_get_channel(session);
            //todo fixme CF_SLA_INTERCEPT -> CF_DEVICES_CHANGED
            switch_channel_set_flag(channel, CF_SLA_INTERCEPT);
            switch_core_session_rwunlock(session);
        } else {
            reply->mutable_error()->set_type(fs::ErrorExecute_Type_ERROR);
            reply->mutable_error()->set_message("No such channel!");
        }

        return Status::OK;
    }

    Status ApiServiceImpl::Broadcast(ServerContext *context, const fs::BroadcastRequest *request,
                                     fs::BroadcastResponse *reply) {
        if (request->id().empty()) {
            reply->mutable_error()->set_type(fs::ErrorExecute_Type_ERROR);
            reply->mutable_error()->set_message("bad request: no call id");
            return Status::OK;
        }

        switch_core_session_t *session;
        session = switch_core_session_locate(request->id().c_str());
        if (session) {
            switch_media_flag_t flags = SMF_NONE;
            switch_channel_t *channel = switch_core_session_get_channel(session);
            auto leg = request->leg();
            if (leg == "both") {
                flags |= (SMF_ECHO_ALEG | SMF_ECHO_BLEG);
            } else if (leg == "aleg") {
                flags |= SMF_ECHO_ALEG;
            } else if (leg == "bleg") {
                flags &= ~SMF_HOLD_BLEG;
                flags |= SMF_ECHO_BLEG;
            } else if (leg == "holdb") {
                flags &= ~SMF_ECHO_BLEG;
                flags |= SMF_HOLD_BLEG;
            } else {
                flags = SMF_ECHO_ALEG | SMF_HOLD_BLEG;
            }

            if (request->wait_for_answer()) {
                while (!switch_channel_test_flag(channel, CF_PARK) && switch_channel_ready(channel)) {
                    switch_log_printf(SWITCH_CHANNEL_SESSION_LOG(session), SWITCH_LOG_DEBUG, "wait for answer\n");
                    switch_ivr_sleep(session, 50, SWITCH_TRUE, NULL);
                }
            }

            if (switch_channel_test_flag(channel, CF_BROADCAST)) {
                switch_log_printf(SWITCH_CHANNEL_SESSION_LOG(session), SWITCH_LOG_DEBUG, "broadcast: stop prev music\n");
                switch_channel_stop_broadcast(channel);
            } else {
                switch_log_printf(SWITCH_CHANNEL_SESSION_LOG(session), SWITCH_LOG_DEBUG, "broadcast: stop prev music\n");
                switch_channel_set_flag_value(channel, CF_BREAK, 2);
            }

            switch_log_printf(SWITCH_CHANNEL_SESSION_LOG(session), SWITCH_LOG_DEBUG, "broadcast: %s\n",
                              request->args().c_str());
            switch_core_session_rwunlock(session);

            if (switch_ivr_broadcast(request->id().c_str(), request->args().c_str(), flags) == SWITCH_STATUS_SUCCESS) {
                *reply->mutable_data() = "OK";
            } else {
                reply->mutable_error()->set_type(fs::ErrorExecute_Type_ERROR);
                reply->mutable_error()->set_message("invalid uuid!");
            }
        } else {
            reply->mutable_error()->set_type(fs::ErrorExecute_Type_ERROR);
            reply->mutable_error()->set_message("No such channel!");
        }

        return Status::OK;
    }

    Status ApiServiceImpl::SetEavesdropState(::grpc::ServerContext *context,
                                             const ::fs::SetEavesdropStateRequest *request,
                                             ::fs::SetEavesdropStateResponse *reply) {
        if (request->id().empty()) {
            reply->mutable_error()->set_type(fs::ErrorExecute_Type_ERROR);
            reply->mutable_error()->set_message("bad request: no call id");
            return Status::OK;
        }

        switch_core_session_t *session;
        session = switch_core_session_locate(request->id().c_str());
        if (session) {
            switch_channel_t *channel = switch_core_session_get_channel(session);
            std::string dtmf;
            if (request->state() == "muted") {
                dtmf = "0";
                switch_channel_set_variable(channel, WBT_EAVESDROP_STATE, request->state().c_str());
            } else if (request->state() == "conference") {
                dtmf = "3";
                switch_channel_set_variable(channel, WBT_EAVESDROP_STATE, request->state().c_str());
            } else {
                dtmf = "2";
                switch_channel_set_variable(channel, WBT_EAVESDROP_STATE, "prompt");
            }

            if (switch_channel_queue_dtmf_string(switch_core_session_get_channel(session), dtmf.c_str()) ==
                SWITCH_STATUS_GENERR) {
            }
            switch_core_session_rwunlock(session);

            switch_log_printf(SWITCH_CHANNEL_LOG, SWITCH_LOG_DEBUG, "eavesdrop: %s set %s\n",
                              request->id().c_str(), dtmf.c_str());

            fire_event(channel, EAVESDROP_EVENT_NAME);
        } else {
            reply->mutable_error()->set_type(fs::ErrorExecute_Type_ERROR);
            reply->mutable_error()->set_message("No such channel!");
        }

        return Status::OK;
    }

    Status ApiServiceImpl::BlindTransfer(::grpc::ServerContext *context, const ::fs::BlindTransferRequest *request,
                                         ::fs::BlindTransferResponse *reply) {
        if (request->id().empty()) {
            reply->mutable_error()->set_type(fs::ErrorExecute_Type_ERROR);
            reply->mutable_error()->set_message("bad request: id is required");
            return Status::OK;
        }


        if (request->destination().empty()) {
            reply->mutable_error()->set_type(fs::ErrorExecute_Type_ERROR);
            reply->mutable_error()->set_message("bad request: destination is required");
            return Status::OK;
        }

        switch_core_session_t *session;
        session = switch_core_session_locate(request->id().c_str());
        if (session) {
            switch_channel_t *channel = switch_core_session_get_channel(session);

            for (const auto &kv: request->variables()) {
                switch_channel_set_variable_var_check(channel, kv.first.c_str(), kv.second.c_str(), SWITCH_FALSE);
            }

            if (switch_ivr_session_transfer(session, request->destination().c_str(), request->dialplan().c_str(),
                                            request->context().c_str()) != SWITCH_STATUS_SUCCESS) {
                reply->mutable_error()->set_type(fs::ErrorExecute_Type_ERROR);
                reply->mutable_error()->set_message("internal error");
            }

            switch_core_session_rwunlock(session);
        } else {
            reply->mutable_error()->set_type(fs::ErrorExecute_Type_ERROR);
            reply->mutable_error()->set_message("No such channel!");
        }

        return Status::OK;
    }

    Status ApiServiceImpl::BreakPark(::grpc::ServerContext *context, const ::fs::BreakParkRequest *request,
                                     ::fs::BreakParkResponse *response) {
        response->set_ok(false);

        if (!request->id().empty()) {
            switch_core_session_t *session;
            session = switch_core_session_locate(request->id().c_str());
            if (session) {
                switch_channel_t *channel = switch_core_session_get_channel(session);

                if (switch_channel_test_flag(channel, CF_PARK)) {
                    switch_channel_clear_flag(channel, CF_PARK);
                    response->set_ok(true);
                }

                switch_core_session_rwunlock(session);
                return Status::OK;
            }
        }

        return Status::OK;
    }

    ServerImpl::ServerImpl(Config config_) {
        if (!config_.grpc_host) {
            char ipV4_[80];
            switch_find_local_ip(ipV4_, sizeof(ipV4_), nullptr, AF_INET);
            config_.grpc_host = std::string(ipV4_).c_str();
        }
        server_address_ = std::string(config_.grpc_host) + ":" + std::to_string(config_.grpc_port);

        if (config_.consul_address) {
            cluster_ = new Cluster(config_.consul_address, config_.grpc_host, config_.grpc_port,
                                   config_.consul_tts_sec, config_.consul_deregister_critical_tts_sec);
        }

        if (config_.push_service) {
            this->pushClient = new PushClient(std::string(config_.push_service));
        } else {
            this->pushClient = nullptr;
        }
        this->push_wait_callback = config_.push_wait_callback;
        this->push_fcm_enabled = config_.push_fcm_enabled && this->pushClient;
        this->push_apn_enabled = config_.push_apn_enabled && this->pushClient;

        this->auto_answer_delay = config_.auto_answer_delay;
        this->allowAMDAi = false;
        if (config_.amd_ai_address) {
            auto amd_ai_address = std::string(config_.amd_ai_address);
            if (!amd_ai_address.empty() && amd_ai_address.size() > 5) {
                this->amdAiChannel_ = grpc::CreateChannel(amd_ai_address, grpc::InsecureChannelCredentials());
                this->allowAMDAi = true;
                this->amdClient_.reset(new AMDClient(this->amdAiChannel_));
                switch_log_printf(SWITCH_CHANNEL_LOG, SWITCH_LOG_NOTICE, "Connect to AMD AI %s\n",
                                  amd_ai_address.c_str());
            }
        }
    }

    std::shared_ptr<grpc::Channel> ServerImpl::AMDAiChannel() {
        return amdAiChannel_;
    }

    bool ServerImpl::AllowAMDAi() const {
        return allowAMDAi;
    }

    void ServerImpl::Run() {
        initServer();
        thread_ = std::thread([&]() {
            switch_log_printf(SWITCH_CHANNEL_LOG, SWITCH_LOG_NOTICE, "Server listening on %s\n",
                              server_address_.c_str());
            server_->Wait();
            switch_log_printf(SWITCH_CHANNEL_LOG, SWITCH_LOG_NOTICE, "Server shutdown\n");
        });
    }

    void ServerImpl::Shutdown() {
        if (server_) {
            server_->Shutdown();
        }

        if (thread_.joinable()) {
            thread_.join();
        }

        if (amdAiChannel_ && amdAiChannel_->GetState(false) != GRPC_CHANNEL_SHUTDOWN) {
            amdAiChannel_.reset();
        }

        if (amdClient_) {
            amdClient_.reset();
        }

        clearVoiceBotCache();

        if (pushClient) {
            delete pushClient;
        }

        delete cluster_;
        server_.reset();
    }

    void ServerImpl::initServer() {
        ServerBuilder builder;
        // Listen on the given address without any authentication mechanism.
        builder.AddListeningPort(server_address_, grpc::InsecureServerCredentials());
        // Register "service" as the instance through which we'll communicate with
        // clients. In this case it corresponds to an *synchronous* service.
        builder.RegisterService(&api_);
        // Finally assemble the server.
        server_ = builder.BuildAndStart();

        if (!server_) {
            this->Shutdown();
            throw "Can't bind to address: " + server_address_;
        }
    }

    Config loadConfig() {
        auto config = Config();
        static switch_xml_config_item_t instructions[] = {
            SWITCH_CONFIG_ITEM(
                "grpc_host",
                SWITCH_CONFIG_STRING,
                CONFIG_RELOADABLE,
                &config.grpc_host,
                nullptr,
                nullptr, "grpc_host", "GRPC server address"),
            SWITCH_CONFIG_ITEM(
                "consul_ttl_sec",
                SWITCH_CONFIG_INT,
                CONFIG_RELOADABLE,
                &config.consul_tts_sec,
                (void *) 60,
                nullptr, nullptr, "GRPC TTL"),
            SWITCH_CONFIG_ITEM(
                "consul_deregister_critical_ttl_sec",
                SWITCH_CONFIG_INT,
                CONFIG_RELOADABLE,
                &config.consul_deregister_critical_tts_sec,
                (void *) 120,
                nullptr, nullptr, "GRPC degeregister critical TTL"),
            SWITCH_CONFIG_ITEM(
                "grpc_port",
                SWITCH_CONFIG_INT,
                CONFIG_RELOADABLE,
                &config.grpc_port,
                (void *) 50051,
                nullptr, nullptr, "GRPC server port"),
            SWITCH_CONFIG_ITEM(
                "consul_address",
                SWITCH_CONFIG_STRING,
                CONFIG_RELOADABLE,
                &config.consul_address,
                nullptr,
                nullptr, "consul_address", "Consul address"),
            SWITCH_CONFIG_ITEM(
                "amd_ai_address",
                SWITCH_CONFIG_STRING,
                CONFIG_RELOADABLE,
                &config.amd_ai_address,
                nullptr,
                nullptr, "amd_ai_address", "AMD stream AI address"),
            SWITCH_CONFIG_ITEM(
                "auto_answer_delay",
                SWITCH_CONFIG_INT,
                CONFIG_RELOADABLE,
                &config.auto_answer_delay,
                (void *) 0,
                nullptr, nullptr, "Auto answer delay time is seconds"),
            SWITCH_CONFIG_ITEM(
                "push_wait_callback",
                SWITCH_CONFIG_INT,
                CONFIG_RELOADABLE,
                &config.push_wait_callback,
                2000,
                nullptr, "push_wait_callback", "Push wait callback time"),
            SWITCH_CONFIG_ITEM(
                "push_service",
                SWITCH_CONFIG_STRING,
                CONFIG_RELOADABLE,
                &config.push_service,
                nullptr,
                nullptr, "push_service", "Push service endpoint"),
            SWITCH_CONFIG_ITEM(
                "heartbeat",
                SWITCH_CONFIG_INT,
                CONFIG_RELOADABLE,
                &config.heartbeat,
                0,
                nullptr, "heartbeat", "Enable Media Heartbeat"),
            SWITCH_CONFIG_ITEM(
                "push_fcm_enabled",
                SWITCH_CONFIG_BOOL,
                CONFIG_RELOADABLE,
                &config.push_fcm_enabled,
                0,
                nullptr, "push_fcm_enabled", "Enable FCM"),
            SWITCH_CONFIG_ITEM(
                "push_apn_enabled",
                SWITCH_CONFIG_BOOL,
                CONFIG_RELOADABLE,
                &config.push_apn_enabled,
                0,
                nullptr, "push_apn_enabled", "Enable APN"),
            SWITCH_CONFIG_ITEM_END()
        };

        if (switch_xml_config_parse_module_settings("grpc.conf", SWITCH_FALSE, instructions) != SWITCH_STATUS_SUCCESS) {
            switch_log_printf(SWITCH_CHANNEL_LOG, SWITCH_LOG_WARNING,
                              "Can't load grpc.conf. Use default GRPC config\n");
        }

        return config;
    }

    std::string toJson(const PushData *data) {
        return "{\"type\":\"call\", \"call_id\":\"" + data->call_id + "\",\"from_number\":\"" + data->from_number +
               "\",\"from_name\":\"" + data->from_name +
               "\",\"direction\":\"" + data->direction + "\",\"auto_answer\":" + std::to_string(data->auto_answer) +
               "}";
    }

    static size_t writeCallback(char *contents, size_t size, size_t nmemb, void *userp) {
        ((std::string *) userp)->append((char *) contents, size * nmemb);
        return size * nmemb;
    }

    std::string ReplaceAll(std::string str, const std::string &from, const std::string &to) {
        size_t start_pos = 0;
        while ((start_pos = str.find(from, start_pos)) != std::string::npos) {
            str.replace(start_pos, from.length(), to);
            start_pos += to.length(); // Handles case where 'to' is a substring of 'from'
        }
        return str;
    }

    bool ServerImpl::UseFCM() const {
        return this->push_fcm_enabled;
    }

    bool ServerImpl::UseAPN() const {
        return this->push_apn_enabled;
    }

    int ServerImpl::PushWaitCallback() const {
        return this->push_wait_callback;
    }

    int ServerImpl::AutoAnswerDelayTime() const {
        return this->auto_answer_delay;
    }

    AsyncClientCall *ServerImpl::AsyncStreamPCMA(int64_t domain_id, const char *uuid, const char *name, int32_t rate) {
        return amdClient_->Stream(domain_id, uuid, name, rate);
    }

    RecognizeCall *ServerImpl::AsyncRecognize(std::string conn, switch_core_session_t *session, int32_t out_rate,
                                              int32_t channel_rate, std::string &dialog_id) {
        auto client = getVoiceBotClient(conn);
        if (!client) {
            switch_log_printf(SWITCH_CHANNEL_LOG, SWITCH_LOG_ERROR,
                              "failed to get Recognize client for connection: %s\n", conn.c_str());
            return nullptr;
        }
        auto call = client->Recognize(dialog_id, out_rate, channel_rate);
        if (!call) {
            switch_log_printf(SWITCH_CHANNEL_LOG, SWITCH_LOG_ERROR,
                              "failed to create Recognize call for session: %s\n",
                              switch_core_session_get_uuid(session));
            return nullptr;
        }

        return call;
    }

    VoiceBotCall *ServerImpl::AsyncVoiceBotStream(std::string conn, switch_core_session_t *session, int32_t model_rate,
                                                  int32_t channel_rate, std::string &start_message) {
        auto client = getVoiceBotClient(conn);
        if (!client) {
            switch_log_printf(SWITCH_CHANNEL_LOG, SWITCH_LOG_ERROR,
                              "failed to get VoiceBot client for connection: %s\n", conn.c_str());
            return nullptr;
        }

        auto call = client->Stream(switch_core_session_get_uuid(session), model_rate, channel_rate, start_message);
        if (!call) {
            switch_log_printf(SWITCH_CHANNEL_LOG, SWITCH_LOG_ERROR,
                              "failed to create VoiceBot call for session: %s\n",
                              switch_core_session_get_uuid(session));
            return nullptr;
        }

        if (switch_mutex_init(&call->mutex, SWITCH_MUTEX_NESTED, switch_core_session_get_pool(session)) !=
            SWITCH_STATUS_SUCCESS) {
            switch_log_printf(SWITCH_CHANNEL_LOG, SWITCH_LOG_ERROR,
                              "failed to initialize mutex for VoiceBot call: %s\n",
                              switch_core_session_get_uuid(session));
            return nullptr;
        }

        if (switch_buffer_create_dynamic(&call->buffer, 1024, 2048, 0) != SWITCH_STATUS_SUCCESS) {
            switch_log_printf(SWITCH_CHANNEL_LOG, SWITCH_LOG_ERROR,
                              "failed to create buffer for VoiceBot call: %s\n",
                              switch_core_session_get_uuid(session));
            switch_mutex_destroy(call->mutex);
            return nullptr;
        }

        switch_buffer_add_mutex(call->buffer, call->mutex);
        return call;
    }

    PushClient *ServerImpl::GetPushClient() {
        return pushClient;
    }

    static void split_str(const std::string &str, const std::string &delimiter, std::vector<std::string> &out) {
        size_t pos = 0;
        std::string s = str;
        while ((pos = s.find(delimiter)) != std::string::npos) {
            out.push_back(s.substr(0, pos));
            s.erase(0, pos + delimiter.length());
        }

        out.push_back(s);
    }

    static switch_status_t wbt_tweaks_on_reporting(switch_core_session_t *session) {
        double talk = 0;
        switch_caller_profile_t *cp = nullptr;
        switch_log_printf(SWITCH_CHANNEL_SESSION_LOG(session), SWITCH_LOG_DEBUG, "start wbt reporting\n");

        auto channel = switch_core_session_get_channel(session);
        auto profile = switch_channel_get_caller_profile(channel);

        for (cp = profile; cp; cp = cp->next) {
            if (cp->times && cp->times->bridged) {
                switch_time_t t2 = cp->times->transferred;
                if (t2 == 0) {
                    t2 = cp->times->hungup ? cp->times->hungup : switch_micro_time_now();
                }
                talk += difftime(t2,
                                 (switch_time_t) (cp->times->bridged));
            }
        }
        switch_channel_set_variable(channel, WBT_TALK_SEC, std::to_string(static_cast<int>(talk / 1000000)).c_str());
        switch_log_printf(SWITCH_CHANNEL_SESSION_LOG(session), SWITCH_LOG_DEBUG, "stop wbt reporting\n");
        return SWITCH_STATUS_SUCCESS;
    }

    static switch_status_t wbt_tweaks_on_init(switch_core_session_t *session) {
        if (heartbeat_interval) {
            auto channel = switch_core_session_get_channel(session);
            switch_core_session_enable_heartbeat(session, heartbeat_interval);
            switch_channel_set_variable_var_check(channel, "wbt_heartbeat", std::to_string(heartbeat_interval).c_str(),
                                                  SWITCH_FALSE);
        }
        return SWITCH_STATUS_SUCCESS;
    }

    static PushData *get_push_body(const char *uuid, switch_channel *channel, int autoDelayTime) {
        auto *pData = new PushData;
        pData->call_id = std::string(uuid);
        const char *name = nullptr;
        const char *number = nullptr;
        const char *wbt_parent_id = switch_channel_get_variable(channel, "wbt_parent_id");
        const char *wbt_auto_answer = switch_channel_get_variable(channel, "wbt_auto_answer");
        pData->hide_number = switch_true(switch_channel_get_variable(channel, "wbt_hide_number"));

        if (wbt_parent_id) {
            pData->direction = "inbound";
            number = switch_channel_get_variable(channel, "wbt_from_number");
            name = switch_channel_get_variable(channel, "wbt_from_name");
        } else {
            pData->direction = "outbound";
            number = switch_channel_get_variable(channel, "wbt_to_number");
            name = switch_channel_get_variable(channel, "wbt_to_name");
            if (!number) {
                number = switch_channel_get_variable(channel, "wbt_destination");
            }
            if (!name) {
                name = number;
            }
        }
        // WMA-158
        if (autoDelayTime > 0 && wbt_auto_answer && !switch_false(wbt_auto_answer)) {
            pData->auto_answer = autoDelayTime;
        } else {
            pData->auto_answer = 0;
        }


        pData->from_name = name ? std::string(name) : "";
        pData->from_number = number ? std::string(number) : "";

        return pData;
    }

    static inline void fire_event(switch_channel_t *channel, const char *name) {
        switch_event_t *event;
        switch_status_t status;
        status = switch_event_create_subclass(&event, SWITCH_EVENT_CLONE, name);
        if (status != SWITCH_STATUS_SUCCESS) {
            return;
        }
        switch_channel_event_set_data(channel, event);
        switch_event_fire(&event);
    }

    static inline void amd_fire_event(switch_channel_t *channel) {
        fire_event(channel, AMD_EVENT_NAME);
    }

    static inline void do_execute(switch_core_session_t *session, switch_channel_t *channel, const char *name) {
        char *arg = NULL;
        char *p;
        int bg = 0;
        const char *variable = switch_channel_get_variable(channel, name);
        char *expanded = NULL;
        char *app = NULL;

        if (!variable) {
            return;
        }

        expanded = switch_channel_expand_variables(channel, variable);
        app = switch_core_session_strdup(session, expanded);

        for (p = app; p && *p; p++) {
            if (*p == ' ' || (*p == ':' && (*(p + 1) != ':'))) {
                *p++ = '\0';
                arg = p;
                break;
            } else if (*p == ':' && (*(p + 1) == ':')) {
                bg++;
                break;
            }
        }

        switch_assert(app != NULL);
        if (!strncasecmp(app, "perl", 4)) {
            bg++;
        }

        if (bg) {
            switch_core_session_execute_application_async(session, app, arg);
        } else {
            switch_core_session_execute_application(session, app, arg);
        }
    }

    static switch_bool_t amd_read_audio_callback(switch_media_bug_t *bug, void *user_data, switch_abc_type_t type) {
        auto *ud = static_cast<Stream *>(user_data);

        switch (type) {
            case SWITCH_ABC_TYPE_INIT: {
                // connect
                try {
                    if (switch_core_media_bug_test_flag(bug, SMBF_ANSWER_REQ)) {
                        switch_core_media_bug_clear_flag(bug, SMBF_ANSWER_REQ);
                    }

                    switch_core_session_get_read_impl(ud->session, &ud->read_impl);

                    auto var = switch_channel_get_variable(ud->channel, "wbt_ai_vad_threshold_deprecated");
                    if (false && var) {
                        auto tmp = atoi(var);
                        if (tmp) {
                            ud->vad = switch_vad_init((int) ud->read_impl.actual_samples_per_second, 1);
                            ud->stop_vad_on_answer =
                                    switch_true(switch_channel_get_variable(ud->channel, "wbt_ai_vad_stop_on_answer"))
                                    == 1;
                            switch_vad_set_param(ud->vad, "thresh", tmp);
                            switch_log_printf(
                                SWITCH_CHANNEL_SESSION_LOG(ud->session),
                                SWITCH_LOG_DEBUG,
                                "amd use vad thresh %d \n", tmp);

                            if ((var = switch_channel_get_variable(ud->channel, "wbt_ai_vad_debug"))) {
                                tmp = atoi(var);
                                if (tmp < 0) tmp = 0;

                                switch_vad_set_param(ud->vad, "debug", tmp);
                            };
                        }
                        var = switch_channel_get_variable(ud->channel, "wbt_vad_max_silence_sec");
                        if (var) {
                            tmp = atoi(var);
                            if (tmp) {
                                ud->max_silence_sec = tmp;
                                switch_log_printf(
                                    SWITCH_CHANNEL_SESSION_LOG(ud->session),
                                    SWITCH_LOG_DEBUG,
                                    "amd use vad maximum silence seconds %d \n", tmp);
                            }
                        }
                    }

                    if (ud->read_impl.actual_samples_per_second != MODEL_RATE) {
                        switch_resample_create(&ud->resampler,
                                               ud->read_impl.actual_samples_per_second,
                                               MODEL_RATE,
                                               320, SWITCH_RESAMPLE_QUALITY, 1);
                    } else {
                        ud->resampler = nullptr;
                    }
                } catch (...) {
                    switch_log_printf(
                        SWITCH_CHANNEL_SESSION_LOG(ud->session),
                        SWITCH_LOG_CRIT,
                        "GRPC stream: SWITCH_ABC_TYPE_INIT \n");
                }

                break;
            }

            case SWITCH_ABC_TYPE_CLOSE: {
                // cleanup
                try {
                    if (ud->resampler) {
                        switch_resample_destroy(&ud->resampler);
                    }

                    ud->client_->Finish();

                    std::string amd_result;
                    std::vector<std::string> amd_results(ud->client_->reply.results().begin(),
                                                         ud->client_->reply.results().end());

                    bool skip_hangup = false;

                    if (ud->client_->reply.result().empty()) {
                        amd_result = "undefined";
                        if (ud->vad && switch_channel_test_flag(ud->channel, CF_ANSWERED)) {
                            amd_result = "silence";
                        }
                        //                        switch_channel_set_variable(ud->channel, "execute_on_answer", NULL); // TODO
                    } else {
                        amd_result = ud->client_->reply.result();
                    }

                    for (auto &l: ud->positive) {
                        if (l == amd_result) {
                            // TODO DEV-4626
                            if (!switch_channel_test_flag(ud->channel, CF_ANSWERED)) {
                                amd_result = "no_answer";
                            } else {
                                skip_hangup = true;
                                do_execute(ud->session, ud->channel, AMD_EXECUTE_VARIABLE);
                            }
                            break;
                        }
                    }

                    if (ud->vad) {
                        switch_vad_destroy(&ud->vad);
                    }

                    switch_channel_set_variable(ud->channel, WBT_AMD_AI, amd_result.c_str());
                    for (auto &r: amd_results) {
                        switch_channel_add_variable_var_check(ud->channel, WBT_AMD_AI_LOG, r.c_str(), SWITCH_FALSE,
                                                              SWITCH_STACK_PUSH);
                    }

                    if (!amd_results.empty()) {
                        std::string s = std::accumulate(std::next(amd_results.begin()), amd_results.end(),
                                                        amd_results[0], // start with first element
                                                        [](std::string a, std::string &b) {
                                                            return std::move(a) + "<-" + b;
                                                        });
                        switch_log_printf(
                            SWITCH_CHANNEL_SESSION_LOG(ud->session),
                            SWITCH_LOG_NOTICE,
                            "ML amd result: %s [%s]\n", amd_result.c_str(), s.c_str());
                    }

                    auto ready = switch_channel_ready(ud->channel);
                    switch_channel_set_variable(ud->channel, WBT_AMD_AI_POSITIVE,
                                                !ready || !skip_hangup ? "false" : "true");
                    if (ready) {
                        amd_fire_event(ud->channel);
                    } else {
                        switch_log_printf(
                            SWITCH_CHANNEL_SESSION_LOG(ud->session),
                            SWITCH_LOG_WARNING,
                            "GRPC stream: skip amd event, channel state is hangup \n");
                    }
                    if (!skip_hangup && !ud->client_->isError) {
                        switch_log_printf(SWITCH_CHANNEL_SESSION_LOG(ud->session),
                            SWITCH_LOG_DEBUG, "GRPC stream: send hangup \n");

                        switch_channel_hangup(ud->channel, SWITCH_CAUSE_NORMAL_UNSPECIFIED);
                    }

                    delete ud->client_;
                    delete ud;
                } catch (...) {
                    switch_log_printf(
                        SWITCH_CHANNEL_SESSION_LOG(ud->session),
                        SWITCH_LOG_CRIT,
                        "GRPC stream: SWITCH_ABC_TYPE_CLOSE \n");
                }
                break;
            }

            case SWITCH_ABC_TYPE_READ:
            case SWITCH_ABC_TYPE_WRITE: {
                uint8_t data[SWITCH_RECOMMENDED_BUFFER_SIZE];
                switch_frame_t read_frame = {0};
                switch_status_t status;

                read_frame.data = data;
                read_frame.buflen = SWITCH_RECOMMENDED_BUFFER_SIZE;

                try {
                    status = switch_core_media_bug_read(bug, &read_frame, SWITCH_FALSE);
                    if (status != SWITCH_STATUS_SUCCESS && status != SWITCH_STATUS_BREAK) {
                        switch_log_printf(
                            SWITCH_CHANNEL_SESSION_LOG(ud->session), SWITCH_LOG_DEBUG,
                            "switch_core_media_bug_read SWITCH_TRUE \n");
                        return SWITCH_TRUE;
                    };

                    switch_vad_state_t vad_state = SWITCH_VAD_STATE_ERROR;

                    if (!ud->answered) {
                        ud->answered = switch_channel_test_flag(ud->channel, CF_ANSWERED) ? true : false;
                        if (ud->answered) {
                            switch_log_printf(SWITCH_CHANNEL_SESSION_LOG(ud->session), SWITCH_LOG_NOTICE, "set answered channel %d\n", ud->answered ? 1 : 0);
                        }
                    }

                    if (ud->vad) {
                        if (!ud->answered) {
                            ud->answered = switch_channel_test_flag(ud->channel, CF_ANSWERED);
                        }
                        if (ud->stop_vad_on_answer && ud->answered) {
                            switch_vad_destroy(&ud->vad);
                            ud->vad = nullptr;
                        } else {
                            vad_state = SWITCH_VAD_STATE_NONE;
                            vad_state = switch_vad_process(ud->vad, (int16_t *) read_frame.data,
                                                           read_frame.datalen / 2);
                            if (vad_state == SWITCH_VAD_STATE_STOP_TALKING) {
                                switch_log_printf(
                                    SWITCH_CHANNEL_SESSION_LOG(ud->session), SWITCH_LOG_DEBUG, "amd vad reset: %s\n",
                                    switch_vad_state2str(vad_state));
                                switch_vad_reset(ud->vad);
                            }

                            if (ud->max_silence_sec) {
                                ud->frame_ms = 1000 / (ud->read_impl.actual_samples_per_second / read_frame.samples);
                                if (vad_state == SWITCH_VAD_STATE_NONE) {
                                    ud->silence_ms += ud->frame_ms;
                                } else {
                                    ud->silence_ms = 0;
                                }

                                switch_log_printf(
                                    SWITCH_CHANNEL_SESSION_LOG(ud->session), SWITCH_LOG_DEBUG,
                                    "amd vad state: %s [silence = %d]\n",
                                    switch_vad_state2str(vad_state), ud->silence_ms / 1000);
                            }
                        }
                    }

                    if (ud->resampler) {
                        uint8_t resample_data[SWITCH_RECOMMENDED_BUFFER_SIZE];
                        auto data = (int16_t *) read_frame.data;
                        switch_resample_process(ud->resampler, data, (int) read_frame.datalen / 2);
                        auto linear_len = ud->resampler->to_len * 2;
                        memcpy(resample_data, ud->resampler->to, linear_len);
                        ud->client_->Write(resample_data, linear_len, ud->answered);
                    } else {
                        ud->client_->Write(read_frame.data, read_frame.datalen,  ud->answered);
                    }

                    if (ud->client_->Finished()) {
                        switch_log_printf(SWITCH_CHANNEL_LOG, SWITCH_LOG_DEBUG, "Finished\n");
                        return SWITCH_FALSE;
                    }

                    if (ud->max_silence_sec && ud->max_silence_sec <= (ud->silence_ms / 1000)) {
                        switch_log_printf(
                            SWITCH_CHANNEL_SESSION_LOG(ud->session), SWITCH_LOG_DEBUG, "Maximum silence seconds\n");
                        return SWITCH_FALSE;
                    }
                } catch (...) {
                    switch_log_printf(
                        SWITCH_CHANNEL_SESSION_LOG(ud->session),
                        SWITCH_LOG_CRIT,
                        "GRPC stream: SWITCH_ABC_TYPE_WRITEs \n");
                }
                break;
            }
        }

        return SWITCH_TRUE;
    }

    static switch_bool_t ai_voice_bot_audio_callback(switch_media_bug_t *bug, void *user_data, switch_abc_type_t type) {
      auto *ud = static_cast<VoiceBotStream *>(user_data);

      switch (type) {
          case SWITCH_ABC_TYPE_INIT: {
              try {
                  if (switch_core_media_bug_test_flag(bug, SMBF_ANSWER_REQ)) {
                      switch_core_media_bug_clear_flag(bug, SMBF_ANSWER_REQ);
                  }

                  // Resampler (channel → model rate)
                  if (ud->client_->model_rate != ud->client_->channel_rate) {
                      int err;
                      ud->rresampler = speex_resampler_init(1,
                                                            ud->client_->channel_rate,
                                                            ud->client_->model_rate,
                                                            10, &err);
                      if (err != 0) {
                          switch_log_printf(SWITCH_CHANNEL_SESSION_LOG(ud->session),
                                            SWITCH_LOG_ERROR,
                                            "GRPC stream: resample %d->%d err=%d\n",
                                            ud->client_->channel_rate,
                                            ud->client_->model_rate, err);
                          return SWITCH_FALSE;
                      }
                  } else {
                      ud->rresampler = nullptr;
                  }

                  // ---- speex_preprocess: AGC + denoise ----
                  // 20 ms frames: 320 samples @ 16k, 160 @ 8k, 480 @ 24k.
                  ud->pp_frame_size = ud->client_->model_rate / 50;
                  ud->pp = speex_preprocess_state_init((int)ud->pp_frame_size,
                                                      ud->client_->model_rate);
                  if (!ud->pp) {
                      switch_log_printf(SWITCH_CHANNEL_SESSION_LOG(ud->session),
                                        SWITCH_LOG_ERROR,
                                        "GRPC stream: preprocess init failed\n");
                      return SWITCH_FALSE;
                  }

                  int enable = 1, disable = 0;
                  ud->hpf_prev_in = ud->hpf_prev_out = 0.0f;

                  spx_int32_t agc_target      = 10000;
                  spx_int32_t agc_max_gain    = 15;
                  spx_int32_t noise_suppress  = -20;
                  spx_int32_t agc_incr        = 6;
                  spx_int32_t agc_decr        = -20;

                  const float hpf_fc = 120.0f;
                  const float sr    = (float)ud->client_->model_rate;
                  const float rc    = 1.0f / (2.0f * (float)M_PI * hpf_fc);
                  const float dt    = 1.0f / sr;
                  ud->hpf_alpha     = rc / (rc + dt);

                  speex_preprocess_ctl(ud->pp, SPEEX_PREPROCESS_SET_DENOISE,       &enable);
                  speex_preprocess_ctl(ud->pp, SPEEX_PREPROCESS_SET_NOISE_SUPPRESS, &noise_suppress);
                  speex_preprocess_ctl(ud->pp, SPEEX_PREPROCESS_SET_AGC,           &enable);
                  speex_preprocess_ctl(ud->pp, SPEEX_PREPROCESS_SET_AGC_TARGET,    &agc_target);
                  speex_preprocess_ctl(ud->pp, SPEEX_PREPROCESS_SET_AGC_MAX_GAIN,  &agc_max_gain);
                  speex_preprocess_ctl(ud->pp, SPEEX_PREPROCESS_SET_AGC_INCREMENT, &agc_incr);
                  speex_preprocess_ctl(ud->pp, SPEEX_PREPROCESS_SET_AGC_DECREMENT, &agc_decr);
                  speex_preprocess_ctl(ud->pp, SPEEX_PREPROCESS_SET_VAD,           &disable);

                  ud->pp_buf = new spx_int16_t[ud->pp_frame_size];
                  ud->pp_buf_len = 0;

                  switch_log_printf(SWITCH_CHANNEL_SESSION_LOG(ud->session),
                                    SWITCH_LOG_DEBUG,
                                    "GRPC stream: preprocess AGC(target=%d, max=%ddB) + denoise(%ddB), "
                                    "frame=%zu samples @ %d Hz\n",
                                    agc_target, agc_max_gain, noise_suppress,
                                    ud->pp_frame_size, ud->client_->model_rate);
              } catch (...) {
                  switch_log_printf(SWITCH_CHANNEL_SESSION_LOG(ud->session),
                                    SWITCH_LOG_CRIT,
                                    "GRPC stream: SWITCH_ABC_TYPE_INIT exception\n");
              }
              break;
          }

          case SWITCH_ABC_TYPE_CLOSE: {
              try {
                  if (ud->rresampler) {
                      speex_resampler_destroy(ud->rresampler);
                      ud->rresampler = nullptr;
                  }
                  if (ud->pp) {
                      speex_preprocess_state_destroy(ud->pp);
                      ud->pp = nullptr;
                  }
                  if (ud->pp_buf) {
                      delete[] ud->pp_buf;
                      ud->pp_buf = nullptr;
                  }
                  ud->client_->Finish();
              } catch (...) {
                  switch_log_printf(SWITCH_CHANNEL_SESSION_LOG(ud->session),
                                    SWITCH_LOG_CRIT,
                                    "GRPC stream: SWITCH_ABC_TYPE_CLOSE exception\n");
              }
              break;
          }

          case SWITCH_ABC_TYPE_READ: {
              uint8_t data[SWITCH_RECOMMENDED_BUFFER_SIZE];
              switch_frame_t read_frame = {0};
              read_frame.data = data;
              read_frame.buflen = SWITCH_RECOMMENDED_BUFFER_SIZE;

              try {
                  switch_status_t status = switch_core_media_bug_read(bug, &read_frame, SWITCH_FALSE);
                  if (status != SWITCH_STATUS_SUCCESS && status != SWITCH_STATUS_BREAK) {
                      return SWITCH_TRUE;
                  }
                  if (!read_frame.datalen || switch_test_flag(&read_frame, SFF_CNG)) {
                      break;
                  }

                  // Step 1: resample (or pass-through) into a working buffer at model_rate.
                  spx_int16_t work[SWITCH_RECOMMENDED_BUFFER_SIZE];
                  spx_uint32_t work_len;
                  if (ud->rresampler) {
                      spx_uint32_t out_len = SWITCH_RECOMMENDED_BUFFER_SIZE;
                      spx_uint32_t in_len  = read_frame.samples;
                      speex_resampler_process_interleaved_int(
                          ud->rresampler,
                          static_cast<const spx_int16_t *>(read_frame.data),
                          &in_len,
                          &work[0],
                          &out_len);
                      work_len = out_len;
                  } else {
                      work_len = read_frame.datalen / 2;
                      if (work_len > SWITCH_RECOMMENDED_BUFFER_SIZE) {
                          work_len = SWITCH_RECOMMENDED_BUFFER_SIZE;
                      }
                      memcpy(work, read_frame.data, work_len * sizeof(spx_int16_t));
                  }

                  // Step 2: framer — speex_preprocess_run wants exactly pp_frame_size samples.
                  //         Accumulate, process on each full frame, send over gRPC.
                  spx_uint32_t consumed = 0;
                  while (consumed < work_len) {
                      size_t need = ud->pp_frame_size - ud->pp_buf_len;
                      size_t avail = work_len - consumed;
                      size_t take = (avail < need) ? avail : need;

                      memcpy(ud->pp_buf + ud->pp_buf_len,
                             work + consumed,
                             take * sizeof(spx_int16_t));
                      ud->pp_buf_len += take;
                      consumed       += take;

                      if (ud->pp_buf_len == ud->pp_frame_size) {
                          // in-place denoise + AGC
                          // 1-pole HPF @ ~120 Hz, alpha = RC/(RC+dt), RC=1/(2*pi*fc)
                          for (size_t i = 0; i < ud->pp_frame_size; i++) {
                              float x = (float)ud->pp_buf[i];
                              float y = ud->hpf_alpha * (ud->hpf_prev_out + x - ud->hpf_prev_in);
                              ud->hpf_prev_in = x;
                              ud->hpf_prev_out = y;
                              if (y >  32767.0f) y =  32767.0f;
                              else if (y < -32768.0f) y = -32768.0f;
                              ud->pp_buf[i] = (spx_int16_t)y;
                          }

                          speex_preprocess_run(ud->pp, ud->pp_buf);

                          bool ok = ud->client_->Write(ud->pp_buf,
                                                       ud->pp_frame_size * sizeof(spx_int16_t));
                          ud->pp_buf_len = 0;
                          if (!ok) {
                              switch_log_printf(SWITCH_CHANNEL_SESSION_LOG(ud->session),
                                                SWITCH_LOG_CRIT,
                                                "GRPC stream: error send\n");
                              return SWITCH_FALSE;
                          }
                      }
                  }
              } catch (...) {
                  switch_log_printf(SWITCH_CHANNEL_SESSION_LOG(ud->session),
                                    SWITCH_LOG_CRIT,
                                    "GRPC stream: SWITCH_ABC_TYPE_READ exception\n");
              }
              break;
          }
      }

      return SWITCH_TRUE;
  }


    static switch_bool_t recognizer_audio_callback(switch_media_bug_t *bug, void *user_data, switch_abc_type_t type) {
        auto *ud = static_cast<RecognizeStream *>(user_data);

        switch (type) {
            case SWITCH_ABC_TYPE_INIT: {
                // connect
                try {
                    switch_channel_set_variable(ud->channel, "wbt_stt_final", "false");
                    switch_channel_set_variable(ud->channel, "wbt_play_sleep_timeout", nullptr);
                    switch_channel_set_variable(ud->channel, "wbt_stt_error", nullptr);
                    if (switch_core_media_bug_test_flag(bug, SMBF_ANSWER_REQ)) {
                        switch_core_media_bug_clear_flag(bug, SMBF_ANSWER_REQ);
                    }

                    //                    switch_core_session_get_read_impl(ud->session, &ud->read_impl);

                    if (ud->client_->out_rate != ud->client_->channel_rate) {
                        // Channel rate ?
                        int err;
                        ud->rresampler = speex_resampler_init(1, ud->client_->channel_rate, ud->client_->out_rate,
                                                              SWITCH_RESAMPLE_QUALITY, &err);
                        if (0 != err) {
                            switch_log_printf(
                                SWITCH_CHANNEL_SESSION_LOG(ud->session),
                                SWITCH_LOG_ERROR,
                                "GRPC stream: writer resample from %d to %d err: %d\n", ud->client_->channel_rate,
                                ud->client_->out_rate, err);
                            return SWITCH_FALSE;
                        }

                        switch_log_printf(
                            SWITCH_CHANNEL_SESSION_LOG(ud->session),
                            SWITCH_LOG_DEBUG,
                            "GRPC stream: writer resample from %d to %d \n", ud->client_->channel_rate,
                            ud->client_->out_rate);
                    } else {
                        ud->rresampler = nullptr;
                    }
                } catch (...) {
                    switch_log_printf(
                        SWITCH_CHANNEL_SESSION_LOG(ud->session),
                        SWITCH_LOG_CRIT,
                        "GRPC stream: SWITCH_ABC_TYPE_INIT \n");
                }

                break;
            }

            case SWITCH_ABC_TYPE_CLOSE: {
                // cleanup
                try {
                    if (ud->rresampler) {
                        speex_resampler_destroy(ud->rresampler);
                        ud->rresampler = nullptr;
                    }

                    if (ud->vad) {
                        switch_vad_destroy(&ud->vad);
                        ud->vad = nullptr;
                    }

                    if (ud->client_) {
                        switch_channel_set_variable(ud->channel, "wbt_stt_final", "true");
                        if (ud->client_->interrupted) {
                            switch_log_printf(
                                SWITCH_CHANNEL_SESSION_LOG(ud->session), SWITCH_LOG_DEBUG,
                                "grpc_read_thread: set cancel\n");
                            switch_channel_t *channel = switch_core_session_get_channel(ud->session);
                            if (switch_channel_test_flag(channel, CF_BROADCAST)) {
                                switch_channel_stop_broadcast(channel);
                            } else {
                                switch_channel_set_flag_value(channel, CF_BREAK, 1);
                            }
                        }
                        ud->client_->Finish();
                        delete ud->client_;
                        ud->client_ = nullptr;
                    }
                } catch (...) {
                    switch_log_printf(
                        SWITCH_CHANNEL_SESSION_LOG(ud->session),
                        SWITCH_LOG_CRIT,
                        "GRPC stream: SWITCH_ABC_TYPE_CLOSE \n");
                }
                delete ud;
                break;
            }

            case SWITCH_ABC_TYPE_READ: {
                uint8_t data[SWITCH_RECOMMENDED_BUFFER_SIZE];
                switch_frame_t read_frame = {0};
                switch_status_t status;

                read_frame.data = data;
                read_frame.buflen = SWITCH_RECOMMENDED_BUFFER_SIZE;

                auto current_vars = ud->client_->flushVars(); // This thread checks and consumes
                if (!current_vars.empty()) {
                    switch_log_printf(
                        SWITCH_CHANNEL_SESSION_LOG(ud->session), SWITCH_LOG_DEBUG, "received new variables:\n");
                    for (const auto &pair: current_vars) {
                        switch_log_printf(
                            SWITCH_CHANNEL_SESSION_LOG(ud->session), SWITCH_LOG_DEBUG, "  %s: %s\n", pair.first.c_str(),
                            pair.second.c_str());
                        switch_channel_set_variable(ud->channel, pair.first.c_str(), pair.second.c_str());
                    }
                }

                if (ud->client_->breakStream()) {
                    switch_log_printf(
                        SWITCH_CHANNEL_SESSION_LOG(ud->session),
                        SWITCH_LOG_CRIT,
                        "GRPC stream: receive break \n");
                    return SWITCH_FALSE;
                }

                try {
                    bool ok;
                    status = switch_core_media_bug_read(bug, &read_frame, SWITCH_FALSE);
                    if (status != SWITCH_STATUS_SUCCESS && status != SWITCH_STATUS_BREAK) {
                        switch_log_printf(
                            SWITCH_CHANNEL_SESSION_LOG(ud->session), SWITCH_LOG_DEBUG,
                            "switch_core_media_bug_read SWITCH_TRUE \n");
                        return SWITCH_TRUE;
                    };

                    if (ud->vad) {
                        auto frame_ms = 1000 / (ud->sample_rate / read_frame.samples);
                        if (ud->vad_timeout > -1) {
                            switch_vad_state_t state = switch_vad_process(ud->vad, static_cast<int16_t *>(read_frame.data),
                                                                          read_frame.datalen / 2);

//                            switch_log_printf(SWITCH_CHANNEL_SESSION_LOG(session), SWITCH_LOG_DEBUG, "amd vad reset: %s\n",
//                                              switch_vad_state2str(state));
                            if (state == SWITCH_VAD_STATE_START_TALKING) {
                                switch_log_printf(SWITCH_CHANNEL_SESSION_LOG(ud->session), SWITCH_LOG_INFO,
                                                  "detect talking...\n");
                                ud->vad_timeout = -1;
                            } else {
                                ud->silence_ms += frame_ms;
                                if (ud->silence_ms >= ud->vad_timeout) {
                                    switch_log_printf(SWITCH_CHANNEL_SESSION_LOG(ud->session), SWITCH_LOG_INFO,
                                                      "break talking... timeout silence %d\n", ud->silence_ms);

                                    switch_channel_set_variable_printf(switch_core_session_get_channel(ud->session), "wbt_stt_error", "vad_break");


                                    switch_channel_t *channel = switch_core_session_get_channel(ud->session);
                                    if (switch_channel_test_flag(channel, CF_BROADCAST)) {
                                        switch_channel_stop_broadcast(channel);
                                    } else {
                                        switch_channel_set_flag_value(channel, CF_BREAK, 1);
                                    }


                                    return SWITCH_FALSE;
                                }
                            }
                        }
                    }

                    //
                    if (ud->rresampler) {
                        spx_int16_t out[SWITCH_RECOMMENDED_BUFFER_SIZE];
                        spx_uint32_t out_len = SWITCH_RECOMMENDED_BUFFER_SIZE;
                        spx_uint32_t in_len = read_frame.samples;

                        speex_resampler_process_interleaved_int(
                            ud->rresampler,
                            static_cast<const spx_int16_t *>(read_frame.data),
                            &in_len,
                            &out[0],
                            &out_len);
                        ok = ud->client_->Write(&out[0], sizeof(spx_int16_t) * out_len);
                    } else {
                        ok = ud->client_->Write(read_frame.data, read_frame.datalen);
                    }

                    if (!ok) {
                        switch_log_printf(
                            SWITCH_CHANNEL_SESSION_LOG(ud->session),
                            SWITCH_LOG_CRIT,
                            "GRPC stream: error send \n");
                        return SWITCH_FALSE;
                    }
                } catch (...) {
                    switch_log_printf(
                        SWITCH_CHANNEL_SESSION_LOG(ud->session),
                        SWITCH_LOG_CRIT,
                        "GRPC stream: SWITCH_ABC_TYPE_WRITEs \n");
                }
                break;
            }
        }

        return SWITCH_TRUE;
    }

    SWITCH_STANDARD_APP(wbt_voice_bot_function2) {
        switch_channel_t *channel = switch_core_session_get_channel(session);
        char *mycmd = NULL, *argv[3] = {0};
        int argc = 0;
        size_t voice_len = 0;
        switch_media_bug_t *bug = nullptr;
        switch_media_bug_flag_t flags = SMBF_READ_STREAM;
        mod_grpc::VoiceBotStream *ud = nullptr;
        switch_frame_t write_frame = {0};
        void *abuf = NULL;
        switch_codec_implementation_t imp = {};
        switch_codec_t codec = {0};
        switch_frame_t *read_frame = {0};
        switch_status_t status = SWITCH_STATUS_SUCCESS;
        write_frame.codec = NULL;
        int model_rate = 16000;
        std::string start_message = "";
        google::protobuf::Map<std::string, std::string> current_vars;

        if (!zstr(data) && (mycmd = strdup(data))) {
            argc = switch_separate_string(mycmd, ' ', argv, (sizeof(argv) / sizeof(argv[0])));
        }

        if (argc < 1) {
            // TODO ERROR
        }

        if (argc > 1) {
            model_rate = atoi(argv[1]);
        }


        if (argc > 2) {
            start_message = std::string(argv[2]);
        }

        switch_core_session_get_read_impl(session, &imp);

        if (model_rate == 0) {
            model_rate = imp.actual_samples_per_second;
        }
        switch_log_printf(SWITCH_CHANNEL_SESSION_LOG(session), SWITCH_LOG_DEBUG, "connection %s\n", argv[0]);
        switch_log_printf(SWITCH_CHANNEL_SESSION_LOG(session), SWITCH_LOG_DEBUG, "send rate %d\n", model_rate);
        switch_log_printf(SWITCH_CHANNEL_SESSION_LOG(session), SWITCH_LOG_DEBUG, "channel rate %d\n",
                          imp.actual_samples_per_second);

        ud = new mod_grpc::VoiceBotStream{};
        ud->client_ = server_->AsyncVoiceBotStream(argv[0], session, model_rate, imp.actual_samples_per_second,
                                                   start_message);
        if (!ud->client_) {
            switch_log_printf(SWITCH_CHANNEL_SESSION_LOG(session), SWITCH_LOG_ERROR, "not found bot connection %s\n",
                              data);
            goto cleanup_;
        }

        if (switch_core_codec_init(&codec,
                                   "L16",
                                   NULL,
                                   NULL,
                                   imp.actual_samples_per_second,
                                   imp.microseconds_per_packet / 1000,
                                   imp.number_of_channels,
                                   SWITCH_CODEC_FLAG_ENCODE | SWITCH_CODEC_FLAG_DECODE, NULL,
                                   switch_core_session_get_pool(session)) != SWITCH_STATUS_SUCCESS) {
            switch_log_printf(SWITCH_CHANNEL_SESSION_LOG(session), SWITCH_LOG_ERROR,
                              "Codec Error L16@%uhz %u channels %dms\n",
                              imp.actual_samples_per_second, imp.number_of_channels,
                              imp.microseconds_per_packet / 1000);
            goto cleanup_;
        }


        switch_log_printf(SWITCH_CHANNEL_SESSION_LOG(session), SWITCH_LOG_DEBUG,
                          "Codec Activated L16@%uhz %u channels %dms\n",
                          imp.actual_samples_per_second, imp.number_of_channels, imp.microseconds_per_packet / 1000);

        write_frame.codec = &codec;
        switch_zmalloc(abuf, SWITCH_RECOMMENDED_BUFFER_SIZE);
        write_frame.data = abuf;
        write_frame.buflen = SWITCH_RECOMMENDED_BUFFER_SIZE;
        write_frame.datalen = imp.decoded_bytes_per_packet;
        write_frame.samples = write_frame.datalen / sizeof(int16_t);

        ud->session = session;
        ud->channel = channel;

        ud->client_->Listen();

        if (switch_core_media_bug_add(
                session,
                BUG_STREAM_NAME,
                nullptr,
                ai_voice_bot_audio_callback,
                ud, //user_data
                0,
                flags,
                &bug) != SWITCH_STATUS_SUCCESS) {
            switch_log_printf(SWITCH_CHANNEL_SESSION_LOG(session), SWITCH_LOG_ERROR,
                              "Can not add media bug.  Media not enabled on channel\n");
            goto cleanup_;
        }

        while (switch_channel_ready(channel)) {
            status = switch_core_session_read_frame(session, &read_frame, SWITCH_IO_FLAG_NONE, 0);

            if (!SWITCH_READ_ACCEPTABLE(status)) {
                break;
            }

            switch_ivr_parse_all_events(session);

            switch_buffer_lock(ud->client_->buffer);
            voice_len = switch_buffer_inuse(ud->client_->buffer);
            if (voice_len >= write_frame.datalen) {
                switch_buffer_read(ud->client_->buffer, write_frame.data, write_frame.datalen);
            } else {
                switch_generate_sln_silence((int16_t *) write_frame.data, write_frame.samples, imp.number_of_channels,
                                            -1);
            }
            switch_buffer_unlock(ud->client_->buffer);

            current_vars = ud->client_->flushVars(); // This thread checks and consumes
            if (!current_vars.empty()) {
                switch_log_printf(SWITCH_CHANNEL_SESSION_LOG(session), SWITCH_LOG_DEBUG, "received new variables:\n");
                for (const auto &pair: current_vars) {
                    switch_log_printf(
                        SWITCH_CHANNEL_SESSION_LOG(session), SWITCH_LOG_DEBUG, "  %s: %s\n", pair.first.c_str(),
                        pair.second.c_str());
                    switch_channel_set_variable(channel, pair.first.c_str(), pair.second.c_str());
                }
            }

            if (ud->client_->breakStream() && voice_len < write_frame.datalen) {
                break;
            }

            switch_core_session_write_frame(session, &write_frame, SWITCH_IO_FLAG_NONE, 0);
        }

    cleanup_:

        if (bug) {
            switch_core_media_bug_remove(session, &bug);
        }

        if (write_frame.codec) {
            switch_core_codec_destroy(write_frame.codec);
            write_frame.codec = NULL;
        }
        switch_safe_free(mycmd);
        if (ud) {
            if (ud->client_) {
                ud->client_->Finish();
                delete ud->client_;
            }
            delete ud;
        }
        switch_log_printf(SWITCH_CHANNEL_SESSION_LOG(session), SWITCH_LOG_DEBUG, "done voice bot\n");
    }

#define WBT_AMD_SYNTAX "<positive labels>"
    SWITCH_STANDARD_APP(wbt_amd_function) {
        switch_channel_t *channel = switch_core_session_get_channel(session);
        switch_media_bug_t *bug = nullptr;
        switch_media_bug_flag_t flags = SMBF_READ_STREAM; //SMBF_WRITE_STREAM;
        int64_t domain_id = 0;
        std::vector<std::string> positive_labels;
        const char *err = nullptr;
        const char *tmp = nullptr;
        Stream *ud = nullptr;

        if (!server_->AllowAMDAi()) {
            err = "ai_disabled";
            goto error_;
        }

        if (!zstr(data)) {
            split_str(std::string(data), ",", positive_labels);
        } else {
            err = "ai_bad_request";
            goto error_;
        }

        tmp = switch_channel_get_variable(channel, "sip_h_X-Webitel-Domain-Id");
        if (!tmp || !(domain_id = atoi(tmp))) {
            switch_log_printf(SWITCH_CHANNEL_SESSION_LOG(session), SWITCH_LOG_ERROR,
                              "Can not stream session.  Not found sip_h_X-Webitel-Domain-Id\n");
            err = "ai_bad_request";
            goto error_;
        }

        if (!switch_channel_media_up(channel) || !switch_core_session_get_read_codec(session)) {
            switch_log_printf(SWITCH_CHANNEL_SESSION_LOG(session), SWITCH_LOG_ERROR,
                              "Can not stream session.  Media not enabled on channel\n");
            err = "ai_no_media";
            goto error_;
        }

        ud = new Stream;
        ud->session = session;
        ud->channel = channel;
        ud->positive = std::move(positive_labels);
        ud->client_ = server_->AsyncStreamPCMA(domain_id, switch_channel_get_uuid(channel),
                                               switch_channel_get_uuid(channel), MODEL_RATE);
        ud->vad = nullptr;
        ud->max_silence_sec = 0;
        ud->silence_ms = 0;
        ud->answered = false;

        if (!ud->client_) {
            err = "ai_create_client";
            goto error_;
        }

        if (switch_core_media_bug_add(
                session,
                BUG_STREAM_NAME,
                nullptr,
                amd_read_audio_callback,
                ud, //user_data
                0, //TODO
                flags,
                &bug) != SWITCH_STATUS_SUCCESS) {
            switch_log_printf(SWITCH_CHANNEL_SESSION_LOG(session), SWITCH_LOG_ERROR,
                              "Can not add media bug.  Media not enabled on channel\n");
            err = "ai_no_media";
            goto error_;
        }
        return;

    error_:
        // todo add positive application ?
        delete ud;

        switch_channel_set_variable(channel, WBT_AMD_AI_ERROR, err);
        switch_channel_set_variable(channel, "execute_on_answer", nullptr); // TODO
        amd_fire_event(channel);
        do_execute(session, channel, AMD_EXECUTE_VARIABLE);
        switch_log_printf(SWITCH_CHANNEL_SESSION_LOG(session), SWITCH_LOG_ERROR, "AMD error code: %s\n", err);
    }

    // ringback played to the caller while wbt_send_hook waits for the pushed device
    struct push_wait_ringback_t {
        switch_channel_t *peer;     // B-leg: ConfirmPush sets CF_SLA_INTERCEPT on it
        switch_time_t deadline;     // end of the wait, microseconds
    };

    static switch_status_t push_wait_ringback_frame(switch_core_session_t *session, switch_frame_t *frame, void *user_data) {
        auto wait = static_cast<push_wait_ringback_t *>(user_data);
        if (switch_channel_test_flag(wait->peer, CF_SLA_INTERCEPT) || switch_channel_down(wait->peer) ||
            switch_micro_time_now() >= wait->deadline) {
            return SWITCH_STATUS_BREAK;
        }
        return SWITCH_STATUS_SUCCESS;
    }

    // Plays ringback to the caller (A-leg, its media is up) until the device confirms the push, the wait
    // times out or a leg hangs up. The tone is the caller's "ringback" when it is a tone, else 425 Hz 1s/4s.
    static void push_wait_play_ringback(switch_core_session_t *a_session, switch_channel_t *a_channel, push_wait_ringback_t *wait) {
        const char *ringback = switch_channel_get_variable(a_channel, "ringback");
        const char *tone = "%(1000,4000,425)";
        if (!zstr(ringback) && !strncmp(ringback, "%(", 2)) {
            tone = ringback;
        }
        const char *path = switch_core_session_sprintf(a_session, "tone_stream://%s;loops=-1", tone);

        switch_input_args_t args = {0};
        args.read_frame_callback = push_wait_ringback_frame;
        args.user_data = wait;

        switch_log_printf(SWITCH_CHANNEL_SESSION_LOG(a_session), SWITCH_LOG_DEBUG,
                          "play ringback %s while waiting for the device\n", path);
        switch_ivr_play_file(a_session, nullptr, path, &args);
    }

    SWITCH_STANDARD_APP(wbr_send_hook_function) {
        auto channel = switch_core_session_get_channel(session);
        auto dir = switch_channel_get_variable(channel, "sip_h_X-Webitel-Direction");
        if (!dir || strcmp(dir, "internal") != 0) {
            return;
        }
        auto uuid = switch_channel_get_uuid(channel);
        if (!uuid || !server_->GetPushClient()) {
            //todo
            return;
        }

        switch_log_printf(SWITCH_CHANNEL_SESSION_LOG(session), SWITCH_LOG_DEBUG, "checking tweaks for %s\n", uuid);
        const char *wbt_push_fcm = switch_channel_get_variable(channel, "wbt_push_fcm");
        const char *wbt_push_apn = switch_channel_get_variable(channel, "wbt_push_apn");
        int send = 0;
        auto pData = get_push_body(uuid, channel, server_->AutoAnswerDelayTime());
        std::vector<std::string> android;
        std::vector<std::string> apple;

        if (wbt_push_fcm && server_->UseFCM()) {
            split_str(wbt_push_fcm, "::", android);
        }
        if (wbt_push_apn && server_->UseAPN()) {
            split_str(wbt_push_apn, "::", apple);
        }

        switch_log_printf(SWITCH_CHANNEL_SESSION_LOG(session), SWITCH_LOG_DEBUG, "start push request %s\n", uuid);
        send = server_->GetPushClient()->Send(android, apple, session, server_->PushWaitCallback() + 2000, pData);
        switch_log_printf(SWITCH_CHANNEL_SESSION_LOG(session), SWITCH_LOG_DEBUG,
                          "stop push request %s [send count %d]\n", uuid, send);

        // wbt_push_wait_ms overrides push_wait_callback for this leg: an IM contact registers only
        // after the person accepts the call, which takes longer than an agent app wake-up
        uint32_t wait_ms = server_->PushWaitCallback() > 0 ? (uint32_t) server_->PushWaitCallback() : 0;
        const char *wait_var = switch_channel_get_variable(channel, "wbt_push_wait_ms");
        if (!zstr(wait_var) && atoi(wait_var) > 0) {
            wait_ms = (uint32_t) atoi(wait_var);
        }

        if (send && wait_ms > 0) {
            // execute_on_originate runs in the originating (A) leg's thread before the B-leg is launched,
            // so originate cannot ring the caller while we wait and the caller would hear silence until the
            // device wakes up and registers. Ring the caller ourselves: in-band ringback when its media is
            // already up (early media or answered), otherwise a 180. The caller also ends the wait: when
            // it hangs up there is nobody left to connect.
            switch_core_session_t *a_session = nullptr;
            switch_channel_t *a_channel = nullptr;
            const char *a_uuid = switch_channel_get_variable(channel, "originating_leg_uuid");
            if (!zstr(a_uuid)) {
                a_session = switch_core_session_locate(a_uuid);
                if (a_session) {
                    a_channel = switch_core_session_get_channel(a_session);
                }
            }

            switch_log_printf(SWITCH_CHANNEL_SESSION_LOG(session), SWITCH_LOG_DEBUG, "start wait callback %s [%u]\n",
                              uuid, wait_ms);

            push_wait_ringback_t wait = {channel, switch_micro_time_now() + (switch_time_t) wait_ms * 1000};
            if (a_channel && switch_channel_media_ready(a_channel)) {
                push_wait_play_ringback(a_session, a_channel, &wait);
            } else if (a_channel) {
                switch_log_printf(SWITCH_CHANNEL_SESSION_LOG(session), SWITCH_LOG_DEBUG,
                                  "ring caller %s while waiting for the device\n", a_uuid);
                switch_channel_ring_ready(a_channel);
            }

            // whatever is left of the wait (no caller media, or ringback could not be played)
            switch_time_t left_ms = (wait.deadline - switch_micro_time_now()) / 1000;
            if (left_ms > 0) {
                switch_channel_wait_for_flag(channel, CF_SLA_INTERCEPT, SWITCH_TRUE, (uint32_t) left_ms, a_channel);
            }
            switch_channel_clear_flag(channel, CF_SLA_INTERCEPT);
            switch_log_printf(SWITCH_CHANNEL_SESSION_LOG(session), SWITCH_LOG_DEBUG, "stop wait callback %s\n", uuid);

            if (a_session) {
                switch_core_session_rwunlock(a_session);
            }
        }
        delete pData;
    }

    SWITCH_STANDARD_APP(wbr_queue_function) {
        switch_channel_t *channel = switch_core_session_get_channel(session);

        if (zstr(data)) {
            return;
        }

        while (switch_channel_ready(channel)) {
            switch_status_t pstatus = switch_ivr_play_file(session, NULL, data,
                                                           nullptr);

            if (pstatus == SWITCH_STATUS_BREAK || pstatus == SWITCH_STATUS_TIMEOUT) {
                break;
            }
        }
    }

    static switch_bool_t background_noise_callback(switch_media_bug_t *bug, void *user_data, switch_abc_type_t type) {
        switch_core_session_t *session = switch_core_media_bug_get_session(bug);
        switch_channel_t *channel = switch_core_session_get_channel(session);
        background_pvt *bg = (background_pvt *) user_data;

        if (bg->debug) {
            switch_log_printf(SWITCH_CHANNEL_SESSION_LOG(session), SWITCH_LOG_ERROR, "abc type %d\n", type);
        }

        switch (type) {
            case SWITCH_ABC_TYPE_CLOSE:
                switch_core_file_close(bg->fh);

                break;
            case SWITCH_ABC_TYPE_WRITE_REPLACE: {
                int16_t noise_buffer[SWITCH_RECOMMENDED_BUFFER_SIZE / 2];
                switch_size_t samples = sizeof(noise_buffer) / sizeof(noise_buffer[0]);
                switch_frame_t *frame;

                frame = switch_core_media_bug_get_write_replace_frame(bug);

                switch_size_t frame_samples = frame->datalen / sizeof(int16_t);
                if (samples > frame_samples) {
                    samples = frame_samples;
                }

                if (switch_core_file_read(bg->fh, noise_buffer, &samples) == SWITCH_STATUS_SUCCESS) {
                    if (bg->debug) {
                        switch_log_printf(
                            SWITCH_CHANNEL_SESSION_LOG(session), SWITCH_LOG_ERROR, "frame_samples %ld ; samples %ld\\n",
                            frame_samples, samples);
                    }

                    for (switch_size_t i = 0; i < frame_samples && i < samples; i++) {
                        int16_t *audio_data = (int16_t *) frame->data;
                        int32_t mixed_sample = audio_data[i] + (noise_buffer[i] / bg->volume_reduction);

                        /*
                        if (mixed_sample > INT16_MAX) {
                            mixed_sample = INT16_MAX;
                        } else if (mixed_sample < INT16_MIN) {
                            mixed_sample = INT16_MIN;
                        }
                         */

                        audio_data[i] = (int16_t) mixed_sample;
                    }
                    switch_core_media_bug_set_write_replace_frame(bug, frame);
                } else {
                    uint32_t pos = 0;
                    // TODO mod shout not working
                    auto status = switch_core_file_seek(bg->fh, &pos, 0, SEEK_SET);
                    //                    if (bg->debug) {
                    //                        switch_log_printf(SWITCH_CHANNEL_SESSION_LOG(session), SWITCH_LOG_ERROR, "seek status = %d, pos = %d\n", status, pos);
                    //                    }
                }

                break;
            }
            default:
                break;
        }

        return SWITCH_TRUE;
    }

    // file volume_reduction (1-5)
    SWITCH_STANDARD_APP(wbt_background) {
        char *mydata;
        struct background_pvt *b = NULL;
        char *argv[4] = {0};
        int argc;
        int volume_reduction = 1;
        std::string name = "wbt-bg";
        switch_channel_t *channel = switch_core_session_get_channel(session);

        if (!zstr(data) && (mydata = switch_core_session_strdup(session, data))) {
            argc = switch_separate_string(mydata, ' ', argv, (sizeof(argv) / sizeof(argv[0])));
        } else {
            switch_log_printf(SWITCH_CHANNEL_SESSION_LOG(session), SWITCH_LOG_ERROR, "no arguments specified.\n");
            return;
        }

        if (!strcasecmp(argv[0], "stop")) {
            if (argc > 1) {
                name = ("wbt-" + std::string(argv[1]));
            }
            switch_media_bug_t *bug = (switch_media_bug_t *) switch_channel_get_private(channel, name.c_str());
            if (bug) {
                switch_channel_set_private(channel, name.c_str(), NULL);
                switch_core_media_bug_remove(session, &bug);
                switch_log_printf(SWITCH_CHANNEL_SESSION_LOG(session), SWITCH_LOG_ERROR, "stoped\n");
            }
            return;
        } else if (!strcasecmp(argv[0], "start") && argc > 1) {
            if (argc > 2) {
                volume_reduction = atoi(argv[2]);
            }
            if (argc > 3) {
                name = ("wbt-" + std::string(argv[3]));
            }
        } else {
            switch_log_printf(SWITCH_CHANNEL_SESSION_LOG(session), SWITCH_LOG_ERROR, "start/stop\n");
            return;
        }

        if (switch_channel_get_private(channel, name.c_str())) {
            switch_log_printf(SWITCH_CHANNEL_SESSION_LOG(session), SWITCH_LOG_ERROR,
                              "can't start \"%s\" already exists\n", name.c_str());
            return;
        }

        switch_file_handle_t *fh = (switch_file_handle_t *) switch_core_session_alloc(session,
            sizeof(switch_file_handle_t));
        switch_codec_implementation_t write_impl;
        switch_core_session_get_write_impl(session, &write_impl);

        if (switch_core_file_open(fh, argv[1], write_impl.number_of_channels, write_impl.samples_per_second,
                                  SWITCH_FILE_FLAG_READ | SWITCH_FILE_DATA_SHORT, NULL) == SWITCH_STATUS_SUCCESS) {
            switch_media_bug_t *bug;
            b = (background_pvt *) switch_core_session_alloc(session, sizeof(*b));
            b->name = name.c_str();
            b->fh = fh;
            b->volume_reduction = volume_reduction;
            if (b->volume_reduction <= 0) {
                b->volume_reduction = 1;
            }
            b->debug = switch_true(switch_channel_get_variable(channel, "wbt_background_debug"));

            switch_channel_set_variable(channel, SWITCH_SEND_SILENCE_WHEN_IDLE_VARIABLE, "-1");
            switch_channel_set_variable(channel, "wbt_background_play", "true");
            if (switch_core_media_bug_add(session, name.c_str(), NULL, background_noise_callback, b, 0,
                                          SMBF_FIRST | SMBF_WRITE_REPLACE | SMBF_NO_PAUSE, &bug) ==
                SWITCH_STATUS_SUCCESS) {
                switch_channel_set_private(channel, name.c_str(), bug);
                switch_log_printf(SWITCH_CHANNEL_LOG, SWITCH_LOG_INFO, "play background file [%s].\n", argv[1]);
            } else {
                switch_log_printf(SWITCH_CHANNEL_LOG, SWITCH_LOG_ERROR, "can't add media bug.\n");
                switch_core_file_close(fh);
            }
        } else {
            switch_log_printf(SWITCH_CHANNEL_LOG, SWITCH_LOG_ERROR, "can't open file [%s].\n", argv[1]);
        }
    }

    SWITCH_STANDARD_APP(wbt_queue_playback_function) {
        switch_channel_t *channel = switch_core_session_get_channel(session);
        switch_status_t status = SWITCH_STATUS_SUCCESS;
        const char *file = data;

        while (switch_channel_ready(channel)) {
            status = switch_ivr_play_file(session, NULL, file, NULL);

            if (status != SWITCH_STATUS_SUCCESS) {
                break;
            }
        }

        switch (status) {
            case SWITCH_STATUS_SUCCESS:
            case SWITCH_STATUS_BREAK:
                switch_channel_set_variable(channel, SWITCH_CURRENT_APPLICATION_RESPONSE_VARIABLE, "FILE PLAYED");
                break;
            case SWITCH_STATUS_NOTFOUND:
                switch_channel_set_variable(channel, SWITCH_CURRENT_APPLICATION_RESPONSE_VARIABLE, "FILE NOT FOUND");
                break;
            default:
                switch_channel_set_variable(channel, SWITCH_CURRENT_APPLICATION_RESPONSE_VARIABLE, "PLAYBACK ERROR");
                break;
        }
    }

    SWITCH_STANDARD_APP(wbt_blind_transfer_function) {
        switch_log_printf(SWITCH_CHANNEL_LOG, SWITCH_LOG_CRIT, "BLIND TRANSFER\n");
    }

    SWITCH_STANDARD_APP(wbt_update_call_function) {
        auto channel = switch_core_session_get_channel(session);
        // todo - set var ?
        fire_event(channel, WBT_UPDATE_EVENT_NAME);
    }

    static switch_bool_t wbt_ai_cast_callback(switch_media_bug_t *bug, void *user_data, switch_abc_type_t type) {
        switch_buffer_t *buffer = (switch_buffer_t *) user_data;
        uint8_t data[SWITCH_RECOMMENDED_BUFFER_SIZE];
        switch_frame_t frame = {0};

        frame.data = data;
        frame.buflen = SWITCH_RECOMMENDED_BUFFER_SIZE;

        switch_log_printf(SWITCH_CHANNEL_LOG, SWITCH_LOG_DEBUG, "type %d", type);

        switch (type) {
            case SWITCH_ABC_TYPE_INIT:
                break;
            case SWITCH_ABC_TYPE_CLOSE:
                break;
            case SWITCH_ABC_TYPE_READ_PING:
                if (buffer) {
                    if (switch_core_media_bug_read(bug, &frame, SWITCH_TRUE) == SWITCH_STATUS_SUCCESS) {
                        switch_buffer_lock(buffer);
                        switch_buffer_write(buffer, frame.data, frame.datalen);
                        switch_buffer_unlock(buffer);
                    }
                } else {
                    return SWITCH_FALSE;
                }
                break;

            case SWITCH_ABC_TYPE_READ:
                break;
            case SWITCH_ABC_TYPE_WRITE:
                break;
            default:
                break;
        }

        return SWITCH_TRUE;
    }

    SWITCH_STANDARD_APP(wbt_voice_bot_function) {
        switch_frame_t *frame = NULL;
        switch_media_bug_t *bug = NULL;
        switch_buffer_t *buffer = NULL;
        switch_mutex_t *mutex;
        switch_channel_t *channel = switch_core_session_get_channel(session);

        switch_codec_implementation_t read_impl = {};
        switch_core_session_get_read_impl(session, &read_impl);

        if (switch_channel_test_flag(channel, CF_PROXY_MODE)) {
            switch_log_printf(SWITCH_CHANNEL_LOG, SWITCH_LOG_DEBUG, "Stepping into media path so this will work!\n");
            switch_ivr_media(switch_core_session_get_uuid(session), SMF_REBRIDGE);
        }

        switch_mutex_init(&mutex, SWITCH_MUTEX_NESTED, switch_core_session_get_pool(session));
        switch_buffer_create_dynamic(&buffer, 1024, 2048, 0);
        switch_buffer_add_mutex(buffer, mutex);

        if (switch_core_media_bug_add(session, "wbt_ai_cast", NULL,
                                      wbt_ai_cast_callback, buffer, 0,
                                      SMBF_READ_STREAM | SMBF_WRITE_STREAM | SMBF_READ_PING | SMBF_NO_PAUSE |
                                      SMBF_FIRST, &bug) != SWITCH_STATUS_SUCCESS) {
            goto end;
        }

        while (switch_channel_ready(channel)) {
            uint8_t buf[1024];
            switch_size_t bytes = 0;

            if (switch_buffer_inuse(buffer) >= 1024) {
                switch_buffer_lock(buffer);
                bytes = switch_buffer_read(buffer, buf, sizeof(buf));
                switch_buffer_unlock(buffer);
            }


            if (switch_core_session_read_frame(session, &frame, SWITCH_IO_FLAG_NONE, 0) != SWITCH_STATUS_SUCCESS) {
                break;
            }

            if (!bytes) {
                switch_generate_sln_silence((int16_t *) frame->data, (uint32_t) frame->datalen, 1, 1);
            }

            switch_core_session_write_frame(session, frame, SWITCH_IO_FLAG_NONE, 0);
            switch_log_printf(SWITCH_CHANNEL_LOG, SWITCH_LOG_CRIT, "callback bytes %ld\n", bytes);
        }

    end:
        if (bug) {
            switch_core_media_bug_remove(session, &bug);
        }

        if (buffer) {
            switch_buffer_destroy(&buffer);
        }
        //
        //        while (switch_channel_ready(switch_core_session_get_channel(session))) {

        //        }
    }

    SWITCH_STANDARD_API(version_api_function) {
        stream->write_function(stream, "%s\n", MOD_BUILD_VERSION);
        stream->write_function(stream, "grpc: %s", grpc::Version().c_str());
        return SWITCH_STATUS_SUCCESS;
    }

    static size_t stream_callback(void *contents, size_t size, size_t nmemb, void *userp) {
        size_t realsize = size * nmemb;
        char response[1024] = "";
        strncat(response, (const char *) contents, realsize);
        switch_log_printf(SWITCH_CHANNEL_LOG, SWITCH_LOG_CRIT, "stream response: %s\n", response);
        return realsize;
    }

    void parse_url(const std::string &url, std::string &host, std::string &path) {
        size_t pos = url.find("://");
        if (pos != std::string::npos) {
            pos += 3; // Перескакуємо через "://"
            size_t path_pos = url.find('/', pos);
            if (path_pos != std::string::npos) {
                host = url.substr(pos, path_pos - pos);
                path = url.substr(path_pos);
            } else {
                host = url.substr(pos);
                path = "/";
            }
        }
    }

    static int in_http_cache(const char *path) {
        char *result = NULL;
        int found = 0;
        switch_stream_handle_t stream = {0};
        SWITCH_STANDARD_STREAM(stream);
        if (switch_api_execute("http_tryget", path, NULL, &stream) == SWITCH_STATUS_SUCCESS) {
            result = (char *) stream.data;
            found = strncmp(result, "-ERR", 4) != 0;
        } else {
            switch_log_printf(SWITCH_CHANNEL_LOG, SWITCH_LOG_ERROR, "execute http_tryget error\n");
        }
        switch_safe_free(stream.data);
        return found;
    }

    static inline std::string get_prepare_header(std::string path, const char *call_id, const char *id) {
        std::string host;
        std::string path_parsed;

        parse_url(path, host, path_parsed);

        std::ostringstream http_request_stream;
        http_request_stream << "GET " << path_parsed << " HTTP/1.1\r\n"
                << "Host: " << host << "\r\n"
                << "Connection: keep-alive\r\n"
                << "User-Agent: mod_grpc/" MOD_BUILD_VERSION "\r\n" // Додавання заголовку User-Agent
                << "X-TTS-Prepare: true\r\n"
                << (call_id ? "X-TTS-Call-Id: " + std::string(call_id) + "\r\n" : "")
                << (id ? "X-TTS-Prepare-Id: " + std::string(id) + "\r\n" : "")
                << "\r\n";
        return http_request_stream.str();
    }

    static inline void tts_set_result(silence_handle *sh) {
        if (sh->call_id) {
            auto session = switch_core_session_locate(sh->call_id);
            if (session) {
                auto channel = switch_core_session_get_channel(session);
                // switch_channel_add_variable_var_check(channel, "wbt_tts_codes", std::to_string(sh->response_code).c_str(), SWITCH_FALSE, SWITCH_STACK_PUSH);
                switch_channel_set_variable(channel, "wbt_tts_response", std::to_string(sh->response_code).c_str());
                if (sh->response_code == 200) {
                    switch_channel_set_variable(channel, "wbt_tts_error", NULL);
                } else {
                    switch_channel_set_variable(channel, "wbt_tts_error", sh->err ? sh->err : "prepare error");
                }

                switch_core_session_rwunlock(session);
            }
        }
    }

    static switch_status_t silence_stream_file_open(switch_file_handle_t *handle, const char *path) {
        struct silence_handle *sh;
        char *p;

        switch_log_printf(SWITCH_CHANNEL_LOG, SWITCH_LOG_DEBUG, "prepare TTS http %s\n", path);
        sh = (silence_handle *) switch_core_alloc(handle->memory_pool, sizeof(*sh));
        handle->private_info = sh;
        sh->path = switch_core_strdup(handle->memory_pool, path);
        sh->id = nullptr;
        sh->call_id = nullptr;
        sh->samples = 0;
        sh->forever = 1;
        sh->in_cache = 0;
        sh->response_code = 500;
        sh->unavailable = 0;
        sh->err = NULL;
        auto skip_cache = 0;
        size_t sent = 0;
        if (handle->params) {
            skip_cache = switch_true(switch_event_get_header(handle->params, "skip_cache"));
            sh->call_id = switch_core_strdup(handle->memory_pool, switch_event_get_header(handle->params, "call_id"));
            sh->id = switch_core_strdup(handle->memory_pool, switch_event_get_header(handle->params, "id"));
        }

        if (!skip_cache) {
            sh->in_cache = in_http_cache(path);
            switch_log_printf(SWITCH_CHANNEL_LOG, SWITCH_LOG_DEBUG, "prepare TTS in cache %d\n", sh->in_cache);
        }

        if (sh->in_cache) {
            return SWITCH_STATUS_SUCCESS;
        }

        std::string http_request;
        CURL *curl_handle = NULL;
        CURLcode cc;

        curl_handle = curl_easy_init();

        curl_easy_setopt(curl_handle, CURLOPT_URL, path);
        curl_easy_setopt(curl_handle, CURLOPT_ERRORBUFFER, sh->curl_error_buff);
        curl_easy_setopt(curl_handle, CURLOPT_MAXREDIRS, 10);
        curl_easy_setopt(curl_handle, CURLOPT_USERAGENT, "FreeSWITCH(mod_grpc)/" MOD_BUILD_VERSION);
        curl_easy_setopt(curl_handle, CURLOPT_NOSIGNAL, 1);
        curl_easy_setopt(curl_handle, CURLOPT_CONNECTTIMEOUT, 30); /* eventually timeout connect */
        curl_easy_setopt(curl_handle, CURLOPT_LOW_SPEED_LIMIT, 100); /* handle trickle connections */
        curl_easy_setopt(curl_handle, CURLOPT_LOW_SPEED_TIME, 30);
        curl_easy_setopt(curl_handle, CURLOPT_VERBOSE, 1L);
        curl_easy_setopt(curl_handle, CURLOPT_CONNECT_ONLY, 1L);

        auto res = curl_easy_perform(curl_handle);
        if (res != CURLE_OK) {
            switch_log_printf(SWITCH_CHANNEL_LOG, SWITCH_LOG_ERROR, "TTS prepare error: %s\n", curl_easy_strerror(res));
            goto error;
        }

        // Отримання сокета
        res = curl_easy_getinfo(curl_handle, CURLINFO_ACTIVESOCKET, &sh->sockfd);
        if (res != CURLE_OK) {
            switch_log_printf(SWITCH_CHANNEL_LOG, SWITCH_LOG_ERROR, "TTS get socket error: %s\n",
                              curl_easy_strerror(res));
            goto error;
        }

        sh->curl_handle = curl_handle;
        http_request = get_prepare_header(std::string(path), sh->call_id, sh->id);


        switch_log_printf(SWITCH_CHANNEL_LOG, SWITCH_LOG_DEBUG, "send http [fd=%d]: %s\n", sh->sockfd,
                          http_request.c_str());
        // Відправлення HTTP-запиту через сокет
        res = curl_easy_send(curl_handle, http_request.c_str(), http_request.size(), &sent);
        if (res != CURLE_OK) {
            switch_log_printf(SWITCH_CHANNEL_LOG, SWITCH_LOG_ERROR, "send http error: %s\n", curl_easy_strerror(res));
            goto error;
        }

        handle->channels = 1;

        return SWITCH_STATUS_SUCCESS;


    error:
        if (curl_handle) {
            curl_easy_cleanup(curl_handle);
        }
        tts_set_result(sh);
        return SWITCH_STATUS_FALSE;
    }

    static switch_status_t silence_stream_file_close(switch_file_handle_t *handle) {
        struct silence_handle *sh = static_cast<silence_handle *>(handle->private_info);
        if (sh->curl_handle) {
            curl_easy_cleanup(sh->curl_handle);
        }
        tts_set_result(sh);
        switch_log_printf(SWITCH_CHANNEL_LOG, SWITCH_LOG_DEBUG, "TTS prepare close, res code = %ld\n",
                          sh->response_code);
        if (sh->err) {
            free(sh->err);
        }
        return SWITCH_STATUS_SUCCESS;
    }

    void inline extract_http_info_with_json(silence_handle *sh, const char *buffer) {
        const char *http_prefix = "HTTP/1.1 ";
        const char *code_start = strstr(buffer, http_prefix);

        if (code_start) {
            code_start += strlen(http_prefix);
            char *endptr;
            long code = strtol(code_start, &endptr, 10);
            if (endptr != code_start && isspace(*endptr)) {
                sh->response_code = code;

                const char *content_type_header = "Content-Type: application/json";
                const char *double_newline = "\r\n\r\n";

                const char *content_type_pos = strstr(buffer, content_type_header);
                if (content_type_pos) {
                    const char *body_start = strstr(buffer, double_newline);
                    if (body_start) {
                        body_start += strlen(double_newline);
                        size_t json_len = strlen(body_start);
                        if (json_len > 0) {
                            sh->err = (char *) malloc(json_len + 1);
                            if (sh->err) {
                                strcpy(sh->err, body_start);
                            }
                        }
                    }
                }
            }
        }
    }

    static switch_status_t silence_stream_file_read(switch_file_handle_t *handle, void *data, size_t *len) {
        struct silence_handle *sh = static_cast<silence_handle *>(handle->private_info);

        if (sh->in_cache) {
            sh->response_code = 200;
            switch_log_printf(SWITCH_CHANNEL_LOG, SWITCH_LOG_DEBUG, "no need to execute, it's in the cache %s\n",
                              sh->path);
            return SWITCH_STATUS_FALSE;
        }

        int maxfd = -1;
        struct timeval timeout;
        sh->samples += *len;

        fd_set fdread;
        size_t nread;
        CURLcode res;

        // Ініціалізуємо select
        FD_ZERO(&fdread);
        FD_SET(sh->sockfd, &fdread);

        timeout.tv_sec = 0;
        timeout.tv_usec = 10000; // 10 мс

        // Перевіряємо готовність сокета
        int rc = select(sh->sockfd + 1, &fdread, NULL, NULL, &timeout);
        if (rc < 0) {
            // TODO for test DEV-5234
            char buffer[2048];
            res = curl_easy_recv(sh->curl_handle, buffer, sizeof(buffer) - 1, &nread);
            if (res == CURLE_OK) {
                buffer[nread] = '\0'; // Завершуємо строку
                extract_http_info_with_json(sh, buffer);
                switch_log_printf(SWITCH_CHANNEL_LOG, SWITCH_LOG_DEBUG, "TTS prepare receive: \n%s\n", buffer);
                return SWITCH_STATUS_BREAK;
            } else {
                switch_log_printf(SWITCH_CHANNEL_LOG, SWITCH_LOG_ERROR, "TTS prepare curl: %s\n",
                                  curl_easy_strerror(res));
            }
            // TODO for test DEV-5234
            if (errno == 9) {
                switch_log_printf(SWITCH_CHANNEL_LOG, SWITCH_LOG_WARNING, "TTS prepare select, skip : %s\n",
                                  strerror(errno));
                sh->response_code = 200;
            } else if (errno == 11 && sh->unavailable < 10) {
                // Resource temporarily unavailable
                sh->unavailable++;
                switch_log_printf(SWITCH_CHANNEL_LOG, SWITCH_LOG_ERROR,
                                  "TTS prepare select: Resource temporarily unavailable, generate silence, count=%d\n",
                                  sh->unavailable);
                goto silence;
            } else {
                switch_log_printf(SWITCH_CHANNEL_LOG, SWITCH_LOG_ERROR, "TTS prepare select: %s [%d]\n",
                                  strerror(errno), errno);
            }
            return SWITCH_STATUS_FALSE;
        } else if (rc == 0) {
            // Тайм-аут: даних поки немає
            goto silence;
        }

        // Якщо сокет готовий до читання
        if (FD_ISSET(sh->sockfd, &fdread)) {
            char buffer[2048];
            res = curl_easy_recv(sh->curl_handle, buffer, sizeof(buffer) - 1, &nread);
            if (res == CURLE_OK) {
                buffer[nread] = '\0'; // Завершуємо строку
                extract_http_info_with_json(sh, buffer);
                switch_log_printf(SWITCH_CHANNEL_LOG, SWITCH_LOG_DEBUG, "TTS prepare receive: \n%s\n", buffer);
                return SWITCH_STATUS_BREAK;
            } else if (res == CURLE_AGAIN) {
                // Даних поки немає, повторіть спробу пізніше
                switch_log_printf(SWITCH_CHANNEL_LOG, SWITCH_LOG_DEBUG,
                                  "the data is not yet available, we are waiting...\n");
            } else {
                switch_log_printf(SWITCH_CHANNEL_LOG, SWITCH_LOG_ERROR, "read error: %s\n", curl_easy_strerror(res));
                return SWITCH_STATUS_FALSE;
            }
        }
    silence:

        if (handle->samplerate > 0) {
            size_t frame_size = (handle->samplerate * 3) / 20; //  150 мс
            if (*len > frame_size) {
                *len = frame_size;
            }
        } else {
            switch_log_printf(SWITCH_CHANNEL_LOG, SWITCH_LOG_WARNING, "Invalid samplerate: %d\n", handle->samplerate);
            return SWITCH_STATUS_FALSE; // Повертаємо помилку при некоректному samplerate
        }

        switch_log_printf(SWITCH_CHANNEL_LOG, SWITCH_LOG_DEBUG, "prepare TTS send silence %ld channels %d\n", *len,
                          handle->channels);
        switch_generate_sln_silence((int16_t *) data, (uint32_t) *len, handle->channels,
                                    sh->silence ? sh->silence : (uint32_t) -1);

        return SWITCH_STATUS_SUCCESS;
    }


#define WBT_STT_API_SYNTAX "<uuid> [start|stop] <conn> <dialog_id> <rate>"
    SWITCH_STANDARD_API(stt_api_function) {
        char *mycmd = NULL, *argv[6] = {0};
        int argc = 0;
        switch_status_t status = SWITCH_STATUS_FALSE;

        if (!zstr(cmd) && (mycmd = strdup(cmd))) {
            argc = switch_separate_string(mycmd, ' ', argv, (sizeof(argv) / sizeof(argv[0])));
        }

        if (zstr(cmd) ||
            (argc < 2) ||
            (!strcasecmp(argv[1], "stop") && argc < 2) ||
            (!strcasecmp(argv[1], "start") && argc < 5) ||
            zstr(argv[0])) {
            switch_log_printf(SWITCH_CHANNEL_SESSION_LOG(session), SWITCH_LOG_ERROR, "Error with command %s %s %s.\n",
                              cmd, argv[0], argv[1]);
            stream->write_function(stream, "-USAGE: %s\n", WBT_STT_API_SYNTAX);
        } else {
            switch_core_session_t *lsession = NULL;

            if ((lsession = switch_core_session_locate(argv[0]))) {
                if (!strcasecmp(argv[1], "stop")) {
                    switch_log_printf(SWITCH_CHANNEL_SESSION_LOG(lsession), SWITCH_LOG_INFO, "stop transcribing\n"); {
                        switch_channel_t *channel = switch_core_session_get_channel(lsession);
                        switch_media_bug_t *bug;
                        if ((bug = static_cast<switch_media_bug_t *>(
                                 switch_channel_get_private(channel, "__wbt_stt__")))) {
                            switch_channel_set_private(channel, "__wbt_stt__", NULL);
                            switch_core_media_bug_remove(lsession, &bug);
                            status = SWITCH_STATUS_SUCCESS;
                        }
                    }
                    // todo stop
                } else if (!strcasecmp(argv[1], "start")) {
                    switch_log_printf(SWITCH_CHANNEL_SESSION_LOG(lsession), SWITCH_LOG_INFO, "start transcribing\n"); {
                        switch_channel_t *channel = switch_core_session_get_channel(lsession);
                        switch_media_bug_t *bug = nullptr;
                        switch_media_bug_flag_t flags = SMBF_READ_STREAM;
                        mod_grpc::RecognizeStream *ud = nullptr;

                        switch_codec_implementation_t imp = {};
                        int model_rate = 16000;
                        std::string dialog_id = argv[4];
                        model_rate = atoi(argv[3]);

                        google::protobuf::Map<std::string, std::string> current_vars;


                        switch_core_session_get_read_impl(lsession, &imp);

                        if (model_rate == 0) {
                            model_rate = imp.actual_samples_per_second;
                        }

                        switch_log_printf(
                            SWITCH_CHANNEL_SESSION_LOG(lsession), SWITCH_LOG_DEBUG, "connection %s\n", argv[2]);
                        switch_log_printf(
                            SWITCH_CHANNEL_SESSION_LOG(lsession), SWITCH_LOG_DEBUG, "send rate %d\n", model_rate);
                        switch_log_printf(
                            SWITCH_CHANNEL_SESSION_LOG(lsession), SWITCH_LOG_DEBUG, "channel rate %d\n",
                            imp.actual_samples_per_second);

                        ud = new mod_grpc::RecognizeStream{};
                        ud->client_ = server_->AsyncRecognize(argv[2], lsession, model_rate,
                                                              imp.actual_samples_per_second, dialog_id);
                        if (!ud->client_) {
                            switch_log_printf(
                                SWITCH_CHANNEL_SESSION_LOG(lsession), SWITCH_LOG_ERROR, "not found bot connection %s\n",
                                mycmd);
                            delete ud;
                            switch_core_session_rwunlock(lsession);
                            goto done;
                        }

                        ud->session = lsession;
                        ud->channel = channel;
                        ud->vad = nullptr;
                        ud->vad_timeout = 0;
                        ud->silence_ms = 0;
                        ud->sample_rate = imp.samples_per_second;

                        if (argc >= 6) {
                            ud->vad_timeout = atoi(argv[5]);
                            switch_log_printf(
                                SWITCH_CHANNEL_SESSION_LOG(lsession), SWITCH_LOG_DEBUG, "vadTimeout %d\n", ud->vad_timeout);
                        }

                        if (ud->vad_timeout) {
                            ud->vad = switch_vad_init(imp.samples_per_second, imp.number_of_channels);
                            if (ud->vad) {
                                int mode = 1;
                                int silence_ms = 400;
                                int thresh = 200;
                                int voice_ms = 250;
                                int debug = 0;

                                const char *var = switch_channel_get_variable(channel, "RECOGNIZER_VAD_MODE");
                                if (var) {
                                    mode = atoi(var);
                                }
                                var = switch_channel_get_variable(channel, "RECOGNIZER_VAD_SILENCE_MS");
                                if (var) {
                                    silence_ms = atoi(var);
                                }
                                var = switch_channel_get_variable(channel, "RECOGNIZER_VAD_VOICE_MS");
                                if (var) {
                                    voice_ms = atoi(var);
                                }
                                var = switch_channel_get_variable(channel, "RECOGNIZER_VAD_THRESH");
                                if (var) {
                                    thresh = atoi(var);
                                }
                                var = switch_channel_get_variable(channel, "RECOGNIZER_VAD_DEBUG");
                                if (var) {
                                    debug = atoi(var);
                                }
                                switch_vad_set_mode(ud->vad, mode);
                                switch_vad_set_param(ud->vad, "silence_ms", silence_ms);
                                switch_vad_set_param(ud->vad, "voice_ms", voice_ms);
                                switch_vad_set_param(ud->vad, "thresh", thresh);
                                switch_vad_set_param(ud->vad, "debug", debug);

                                switch_log_printf(
                                        SWITCH_CHANNEL_SESSION_LOG(session),
                                        SWITCH_LOG_DEBUG,
                                        "use vad thresh %d \n", thresh);
                            }
                        }

                        if (!ud->client_->Listen(5)) {
                            ud->client_->Finish();
                            delete ud->client_;
                            if (ud->vad) {
                                switch_vad_destroy(&ud->vad);
                            }
                            delete ud;
                            switch_log_printf(
                                SWITCH_CHANNEL_SESSION_LOG(lsession), SWITCH_LOG_ERROR, "timeout connection %s\n",
                                mycmd);
                            switch_core_session_rwunlock(lsession);
                            goto done;
                        };

                        if (switch_core_media_bug_add(
                                lsession,
                                STT_BUG_NAME,
                                nullptr,
                                recognizer_audio_callback,
                                ud, //user_data
                                0,
                                flags,
                                &bug) != SWITCH_STATUS_SUCCESS) {
                            switch_log_printf(
                                SWITCH_CHANNEL_SESSION_LOG(lsession), SWITCH_LOG_ERROR,
                                "Can not add media bug.  Media not enabled on channel\n");
                            ud->client_->Finish();
                            delete ud->client_;
                            if (ud->rresampler) {
                                speex_resampler_destroy(ud->rresampler);
                            }
                            if (ud->vad) {
                                switch_vad_destroy(&ud->vad);
                            }
                            delete ud;
                            switch_core_session_rwunlock(lsession);
                            goto done;
                        }

                        switch_channel_set_private(channel, "__wbt_stt__", bug);
                    }

                    status = SWITCH_STATUS_SUCCESS;
                }

                switch_core_session_rwunlock(lsession);
            }
        }

        if (status == SWITCH_STATUS_SUCCESS) {
            stream->write_function(stream, "+OK Success\n");
        } else {
            stream->write_function(stream, "-ERR Operation Failed\n");
        }

    done:
        switch_safe_free(mycmd);
        return SWITCH_STATUS_SUCCESS;
    }

#define SWITCH_REWIND_STREAM(s) s.end = s.data
#define WBT_SCREENSHOT_API_SYNTAX "<uuid> name path"
    SWITCH_STANDARD_API(screenshot_api_function) {

        // SWITCH_GLOBAL_dirs.cache_dir;
        switch_stream_handle_t stream_png = { 0 };
        SWITCH_STANDARD_STREAM(stream_png);

        char *mycmd = NULL, *argv[6] = {0};
        int argc = 0;

        if (!zstr(cmd) && (mycmd = strdup(cmd))) {
            argc = switch_separate_string(mycmd, ' ', argv, (sizeof(argv) / sizeof(argv[0])));
        }

        if (zstr(cmd) ||
                    (argc < 2) ||
                    zstr(argv[0])) {
            switch_log_printf(SWITCH_CHANNEL_SESSION_LOG(session), SWITCH_LOG_ERROR, "Error with command %s.\n", cmd);
            stream->write_function(stream, "-USAGE: %s\n", WBT_SCREENSHOT_API_SYNTAX);
            return SWITCH_STATUS_FALSE;
        }


        char tempt_file[512], write_cmd[512], http[1024];
        switch_snprintf(tempt_file, sizeof(tempt_file), "%s/wbt_%s.png",SWITCH_GLOBAL_dirs.temp_dir, argv[0]);

        switch_snprintf(write_cmd, sizeof(write_cmd), "%s %s", argv[0], tempt_file);
        switch_snprintf(http, sizeof(http), "%s %s", argv[1], tempt_file);

        switch_log_printf(SWITCH_CHANNEL_SESSION_LOG(session), SWITCH_LOG_ERROR,
            "tempt_file = [%s]\nwrite_cmd = [%s]\n", tempt_file, write_cmd);

        switch_status_t status = switch_api_execute(
            "uuid_write_png",
            write_cmd,
            nullptr,
            &stream_png
        );

        if (status != SWITCH_STATUS_SUCCESS) {
            switch_log_printf(SWITCH_CHANNEL_SESSION_LOG(session), SWITCH_LOG_ERROR,
                "error uuid_write_png %s\n", cmd);
            return status;
        }

        if (stream_png.data) {
            switch_log_printf(SWITCH_CHANNEL_SESSION_LOG(session), SWITCH_LOG_INFO,
                "result uuid_write_png:\n%s\n", (char *) stream_png.data);
        } else {
            switch_log_printf(SWITCH_CHANNEL_SESSION_LOG(session), SWITCH_LOG_WARNING,
                "uuid_write_png unknown response\n");
        }

        switch_log_printf(SWITCH_CHANNEL_SESSION_LOG(session), SWITCH_LOG_ERROR,
        "tempt_file = [%s]\nwrite_cmd = [%s]\n", tempt_file, write_cmd);

        SWITCH_REWIND_STREAM(stream_png);

        status = switch_api_execute(
            "http_put",
            http,
            nullptr,
            &stream_png
        );

        if (status != SWITCH_STATUS_SUCCESS) {
            switch_log_printf(SWITCH_CHANNEL_SESSION_LOG(session), SWITCH_LOG_ERROR,
                "http_put %s\n", cmd);
            return status;
        }

        if (stream_png.data) {
            switch_log_printf(SWITCH_CHANNEL_SESSION_LOG(session), SWITCH_LOG_INFO,
                "http_put response:\n%s\n", (char *) stream_png.data);
        } else {
            switch_log_printf(SWITCH_CHANNEL_SESSION_LOG(session), SWITCH_LOG_WARNING,
                "http_put unknown response.\n");
        }

        unlink(tempt_file);
        switch_safe_free(stream_png.data);
        switch_safe_free(mycmd);

        return SWITCH_STATUS_SUCCESS;
    }

    constexpr const char* kRecordBugName = "session_record";
    constexpr const char* kForceKey = "force";
    constexpr const char* kForceChannelVar = "wbt_record_force";
    constexpr const char* kVarsSkipped = "wbt_record_skipped";
    constexpr const char* kVarSkipReason = "wbt_record_skip_reason";
    constexpr const char* kUsage = "usage: <path> [+<timeout>] [{var1=x,var2=y}]";

    struct EventDeleter {
        void operator()(switch_event_t* e) const noexcept {
            if (e) switch_event_destroy(&e);
        }
    };

    using EventPtr = std::unique_ptr<switch_event_t,EventDeleter>;

    struct RecordArgs {
        const char* path = nullptr;
        uint32_t limit = 0;
        bool force = false;
        EventPtr vars;
    };

    enum class DupReason {None, OwnChannel, PartnerChannel};

    bool parseLimit(std::string_view s, uint32_t& out) {
        if (s.empty()) return false;

        const char* end = s.data() + s.size();
        const auto [ptr, ec] = std::from_chars(s.data(), end, out);

        return ec == std::errc{} && ptr == end;
    }

    bool parseArgs(switch_core_session_t* session, char* data, RecordArgs& out) {
        std::array<char*, 5> tok{};
        const int argc = switch_separate_string(data, ' ', tok.data(), tok.size());

        if (argc < 1 || zstr(tok[0])) {
            switch_log_printf(SWITCH_CHANNEL_SESSION_LOG(session), SWITCH_LOG_ERROR, "%s\n", kUsage);
            return false;
        }
        out.path = tok[0];

        int idx = 1;
        if (idx < argc && *tok[idx] == '+') {
            if (!parseLimit(tok[idx] + 1, out.limit)) {
                switch_log_printf(SWITCH_CHANNEL_SESSION_LOG(session), SWITCH_LOG_ERROR, "invalid timeout '%s'. %s\n", tok[idx], kUsage);
                return false;
            }
            ++idx;
        }

        if (idx < argc) {
            char* raw = tok[idx];
            switch_url_decode(raw);

            switch_event_t* ev = nullptr;
            char* rest = nullptr;
            const auto st = switch_event_create_brackets(raw, '{', '}', ',', &ev, &rest, SWITCH_FALSE);
            out.vars.reset(ev);

            if (st != SWITCH_STATUS_SUCCESS || !out.vars) {
                switch_log_printf(SWITCH_CHANNEL_SESSION_LOG(session), SWITCH_LOG_ERROR, "invalid vars block '%s'. %s\n", raw, kUsage);
                return false;
            }

            if (const char* f = switch_event_get_header(out.vars.get(), kForceKey)) {
                out.force = switch_true(f);
                switch_event_del_header(out.vars.get(), kForceKey);
            }
        }

        if (!out.force) {
            out.force = switch_channel_var_true(switch_core_session_get_channel(session), kForceChannelVar);
        }

        return true;
    }

    DupReason detectDuplicate(switch_core_session_t* session) {
        if (switch_core_media_bug_count(session, kRecordBugName) > 0) {
            return DupReason::OwnChannel;
        }

        switch_core_session_t* peer = nullptr;
        if (switch_core_session_get_partner(session, &peer) == SWITCH_STATUS_SUCCESS) {
            const bool recorded = switch_core_media_bug_count(peer, kRecordBugName) > 0;
            switch_core_session_rwunlock(peer);
            if (recorded) return DupReason::PartnerChannel;
        }

        return DupReason::None;
    }

    void markSkipped(switch_core_session_t* session, DupReason reason){
        switch_channel_t* ch = switch_core_session_get_channel(session);
        switch_channel_set_variable(ch, kVarsSkipped, "true");
        switch_channel_set_variable(ch, kVarSkipReason, reason == DupReason::OwnChannel ? "own_channel" : "partner_channel");
    }

    SWITCH_STANDARD_APP(wbt_record_session_function) {
        if (zstr(data)) {
            switch_log_printf(SWITCH_CHANNEL_SESSION_LOG(session), SWITCH_LOG_ERROR, "%s\n", kUsage);
            return;
        }

        char* args = switch_core_session_strdup(session, data);

        RecordArgs ra;
        if (!parseArgs(session, args, ra)) {
            return;
        }

        if (!ra.force) {
            if (const auto dup = detectDuplicate(session); dup != DupReason::None) {
                switch_log_printf(SWITCH_CHANNEL_SESSION_LOG(session), SWITCH_LOG_WARNING,
                                    "record skipped (%s already recording), path=%s\n",
                                    dup == DupReason::OwnChannel ? "this channel" : "partner channel",
                                    ra.path);
                markSkipped(session, dup);
                return;
                }
            }

        const auto st = switch_ivr_record_session_event(session, ra.path, ra.limit, nullptr, ra.vars.get());
        if (st != SWITCH_STATUS_SUCCESS) {
            switch_log_printf(SWITCH_CHANNEL_SESSION_LOG(session), SWITCH_LOG_ERROR,
                                "failed to start record, path=%s status=%d\n", ra.path, static_cast<int>(st));
        }
    }

    SWITCH_MODULE_LOAD_FUNCTION(mod_grpc_load) {
        try {
            *module_interface = switch_loadable_module_create_module_interface(pool, modname);
            auto config = loadConfig();
            switch_application_interface_t *app_interface;
            switch_api_interface_t *api_interface;
            switch_file_interface_t *file_interface;
            heartbeat_interval = 0;
            if (config.heartbeat) {
                heartbeat_interval = config.heartbeat;
                wbt_state_handlers.on_init = wbt_tweaks_on_init;
                switch_log_printf(SWITCH_CHANNEL_LOG, SWITCH_LOG_DEBUG, "Use session heartbeat, %d seconds\n",
                                  heartbeat_interval);
            }
            switch_core_add_state_handler(&wbt_state_handlers);
            SWITCH_ADD_API(api_interface, "wbt_version", "Show build version", version_api_function, "");
            SWITCH_ADD_API(api_interface, "uuid_wbt_stt", "STT", stt_api_function, WBT_STT_API_SYNTAX);
            SWITCH_ADD_API(api_interface, "uuid_wbt_screenshot", "Screenshot", screenshot_api_function, WBT_SCREENSHOT_API_SYNTAX);
            switch_console_set_complete("add uuid_wbt_stt ::console::list_uuid ");
            switch_console_set_complete("add uuid_wbt_screenshot ::console::list_uuid ");

            SWITCH_ADD_APP(app_interface, "wbt_queue", "wbt_queue", "wbt_queue", wbr_queue_function, "", SAF_NONE);
            SWITCH_ADD_APP(app_interface, "wbt_background", "wbt_background", "wbt_background", wbt_background, "",
                           SAF_NONE);
            SWITCH_ADD_APP(app_interface, "wbt_send_hook", "wbt_send_hook", "wbt_send_hook", wbr_send_hook_function, "",
                           SAF_NONE | SAF_SUPPORT_NOMEDIA);
            SWITCH_ADD_APP(app_interface, "wbt_update_call", "wbt_update_call", "wbt_update_call", wbt_update_call_function, "",
               SAF_NONE | SAF_SUPPORT_NOMEDIA);
            SWITCH_ADD_APP(app_interface, "wbt_voice_bot", "wbt_voice_bot", "wbt_voice_bot", wbt_voice_bot_function2,
                           "", SAF_NONE);
            SWITCH_ADD_APP(app_interface, "wbt_blind_transfer", "wbt_blind_transfer", "wbt_blind_transfer",
                           wbt_blind_transfer_function, "", SAF_NONE);
            SWITCH_ADD_APP(app_interface, "wbt_queue_playback", "wbt_queue_playback", "wbt_queue_playback",
                           wbt_queue_playback_function, "", SAF_NONE);

            SWITCH_ADD_APP(app_interface, "wbt_record_session", "Record Session", "Starts a background recording of the entire session",
                            wbt_record_session_function, "<path> [+<timeout>]", SAF_MEDIA_TAP);


            SWITCH_ADD_APP(
                app_interface,
                BUG_STREAM_NAME,
                BUG_STREAM_NAME,
                BUG_STREAM_NAME,
                wbt_amd_function,
                WBT_AMD_SYNTAX,
                SAF_NONE);

            switch_event_reserve_subclass("SWITCH_EVENT_CUSTOM::" EVENT_NAME);

            file_interface = static_cast<switch_file_interface_t *>(switch_loadable_module_create_interface(
                *module_interface, SWITCH_FILE_INTERFACE));
            file_interface->interface_name = modname;
            file_interface->extens = wbt_cache_supported_formats;
            file_interface->file_open = silence_stream_file_open;
            file_interface->file_close = silence_stream_file_close;
            file_interface->file_read = silence_stream_file_read;

            server_ = new ServerImpl(config);

            server_->Run();
            switch_log_printf(SWITCH_CHANNEL_LOG, SWITCH_LOG_DEBUG, "Module loaded completed FCM=%d APN=%d\n",
                              server_->UseFCM(), server_->UseAPN());
            return SWITCH_STATUS_SUCCESS;
        } catch (std::string &err) {
            switch_log_printf(SWITCH_CHANNEL_LOG, SWITCH_LOG_ERROR, "Error loading GRPC module: %s\n",
                              err.c_str());
            return SWITCH_STATUS_GENERR;
        } catch (std::exception &ex) {
            switch_log_printf(SWITCH_CHANNEL_LOG, SWITCH_LOG_ERROR, "Error loading GRPC module: %s\n",
                              ex.what());
            return SWITCH_STATUS_GENERR;
        } catch (...) {
            // Exceptions must not propogate to C caller
            switch_log_printf(SWITCH_CHANNEL_LOG, SWITCH_LOG_ERROR, "Error loading GRPC module\n");
            return SWITCH_STATUS_GENERR;
        }
    }

    SWITCH_MODULE_SHUTDOWN_FUNCTION(mod_grpc_shutdown) {
        try {
            switch_event_free_subclass("SWITCH_EVENT_CUSTOM::" EVENT_NAME);
            switch_core_remove_state_handler(&wbt_state_handlers);
            server_->Shutdown();
            delete server_;
            google::protobuf::ShutdownProtobufLibrary(); //FIXME CRASH ???
            switch_log_printf(SWITCH_CHANNEL_LOG, SWITCH_LOG_DEBUG, "Module shutting down completed\n");
        } catch (std::exception &ex) {
            switch_log_printf(SWITCH_CHANNEL_LOG, SWITCH_LOG_ERROR, "Error shutting down GRPC module: %s\n",
                              ex.what());
        } catch (...) {
            // Exceptions must not propogate to C caller
            switch_log_printf(SWITCH_CHANNEL_LOG, SWITCH_LOG_ERROR,
                              "Unknown error shutting down GRPC module\n");
        }
        return SWITCH_STATUS_SUCCESS;
    }

    Stream::~Stream() {
        switch_log_printf(SWITCH_CHANNEL_LOG, SWITCH_LOG_DEBUG, "Destroy Stream\n");
    }
}
