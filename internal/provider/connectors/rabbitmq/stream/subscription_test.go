// Copyright © 2026, SAS Institute Inc., Cary, NC, USA.  All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

package stream

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestValidateSubscriptionSource(t *testing.T) {
	options := map[string]string{
		"Offset":        "first",
		"MessageTTL":    "1000",
		"ConsumerGroup": "workers",
	}
	unsupported, err := ValidateSubscriptionSource(options, false, false)
	require.NoError(t, err)
	assert.Empty(t, unsupported)

	unsupported, err = ValidateSubscriptionSource(map[string]string{"Unknown": "value"}, false, false)
	assert.Equal(t, []string{"Unknown"}, unsupported)
	assert.EqualError(t, err, "streams do not support the following source options: [Unknown]")

	unsupported, err = ValidateSubscriptionSource(nil, true, false)
	assert.Empty(t, unsupported)
	assert.EqualError(t, err, "streams do not support AutoDelete or Exclusive")
}

func TestParseMessageTTL(t *testing.T) {
	tests := []struct {
		name    string
		options map[string]string
		want    int64
		wantErr string
	}{
		{name: "unset", options: nil, want: 0},
		{name: "valid", options: map[string]string{"MessageTTL": "1234"}, want: 1234},
		{name: "invalid", options: map[string]string{"MessageTTL": "invalid"}, wantErr: "value for MessageTTL option must be a quoted integer"},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			got, err := ParseMessageTTL(test.options)
			assert.Equal(t, test.want, got)
			if test.wantErr != "" {
				assert.EqualError(t, err, test.wantErr)
			} else {
				assert.NoError(t, err)
			}
		})
	}
}

func TestResolveConsumerName(t *testing.T) {
	options := map[string]string{"ConsumerGroup": "workers"}
	name, err := ResolveConsumerName("orders", false, options)
	require.NoError(t, err)
	assert.Equal(t, "orders", name)

	name, err = ResolveConsumerName("orders", true, options)
	require.NoError(t, err)
	assert.Equal(t, "workers", name)

	name, err = ResolveConsumerName("orders", true, nil)
	assert.Empty(t, name)
	assert.EqualError(t, err, "single active consumer requested but no ConsumerGroup option set")
}

func TestAddDeliveryHeaders(t *testing.T) {
	assert.Equal(t, Port, 5552)

	headers := AddDeliveryHeaders(nil, 42)
	assert.Equal(t, "42", headers[OffsetHeaderName])
	assert.NotContains(t, headers, TimestampInMSHeaderName)

	headers = AddDeliveryHeaders(map[string]string{ReceivedTimeHeaderName: "123456"}, 43)
	assert.Equal(t, "43", headers[OffsetHeaderName])
	assert.Equal(t, "123456", headers[TimestampInMSHeaderName])
}
