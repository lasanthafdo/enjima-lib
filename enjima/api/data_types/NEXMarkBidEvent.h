//
// Created by mjasoria on 2026-12-03.
//

#ifndef ENJIMA_NEXMARK_BID_EVENT_H
#define ENJIMA_NEXMARK_BID_EVENT_H
#include <cstdint>
#include <string>

#include "spdlog/spdlog.h"

namespace enjima::api::data_types {
    class NEXMarkBidEvent {
    public:
        NEXMarkBidEvent() : auctionId_(0), bidderId_(0), price_(0), timestamp_(0) {}

        NEXMarkBidEvent(const std::uint32_t auctionId, const std::uint32_t bidderId, const std::uint64_t price,
                const std::uint64_t timestamp)
            : auctionId_(auctionId), bidderId_(bidderId), price_(price), timestamp_(timestamp)
        {
        }

        void SetTimestamp(const std::uint64_t timestamp)
        {
            timestamp_ = timestamp;
        }

        [[nodiscard]] std::uint32_t GetAuctionId() const
        {
            return auctionId_;
        }

        [[nodiscard]] std::uint32_t GetBidderId() const
        {
            return bidderId_;
        }

        [[nodiscard]] std::uint64_t GetPrice() const
        {
            return price_;
        }

        [[nodiscard]] std::uint64_t GetTimestamp() const
        {
            return timestamp_;
        }

    private:
        // id of auction this bid is for
        std::uint32_t auctionId_;

        // id of the person bidding in auction
        std::uint32_t bidderId_;

        // price of the bid, in cents
        std::uint64_t price_;

        // instant at which this bid was made, in milliseconds since epoch
        // NOTE: This may be earlier than the system's event time
        std::uint64_t timestamp_;
    };
}// namespace enjima::api::data_types


template<>
struct fmt::formatter<enjima::api::data_types::NEXMarkBidEvent> : formatter<string_view> {
    template<typename FormatContext>
    auto format(const enjima::api::data_types::NEXMarkBidEvent& bidEvent, FormatContext& ctx)
    {
        return fmt::format_to(ctx.out(), "NEXMarkBidEvent(auctionId={}, bidderId={}, price={}, timestamp={})",
                bidEvent.GetAuctionId(), bidEvent.GetBidderId(), bidEvent.GetPrice(), bidEvent.GetTimestamp());
    }
};

#endif//ENJIMA_NEXMARK_BID_EVENT_H
